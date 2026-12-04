"""Publish a scope-bounded report from the independently reconciled raw records."""
import html
import json
from pathlib import Path
from statistics import median

from audit_9455 import D, audit, audit_chat, read
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

A=D.parents[1]
prefix="runs/v01-four-9455/"
result=audit()
audit_chat(D/"lifecycle-1204rc01/chat.json")
arms=["native","ray-default","model","controller"]
names=["native vLLM","Ray Serve 默认","RIDE 无 Mod","RIDE 限流层"]
gates={
"G0":["PASS","限定已授权工作区。固定 wheel 和镜像，双模型部署、请求、按 Job ID 卸载得到独立回执。","lifecycle-1204rc01-remove.json"],
"G1":["BLOCKED","双模型各完成流式、非流式生成，未知模型返回 404。单卡隔离取消对照显示断开后仅生成 1/512 token，前后完整请求各生成 128/128。tm3 未分配，缺四个真实副本的分配日志。","lifecycle-1204rc01/chat.json"],
"G2":["PASS","三个独立 Job 就绪。只读身份写入返回 403，单写者配置拒绝冲突，动作去重，状态从 inactive 读回 active，杀掉第三方 Mod 后模型仍返回有效 token。范围限同一受信执行器。","g2-r1/effects.jsonl"],
"G3":["BLOCKED","限流排队和恢复已有实机记录。当前 native KV 后端不支持主动复制，实例控制器拒绝带 Serve 路由前缀的模型地址。复制、弹性排空与恢复尚无实机回执。","controller-capabilities.json"],
"G4":["NOT RUN","完整 MB0–MB4 未达到进入正式对照的条件。单卡 MB1 子实验已完成三组，deadline goodput 增益为 0%。","study-frozen.json"],
"G5":["NOT RUN","已在新的隔离解释器复部署并安全卸载，60 分钟三 Mod 混合负载及发布标签尚缺。","lifecycle-1204rc01-accept.json"]}
mb={
"MB0":"正式 0.3 / 0.8 容量点未校准。四条路径均有真实响应，无法判定开销门槛。",
"MB1":"已完成 4、12 个 program 突发子实验。缺静态 cap 扫描、Ray 调优与重写前缀负对照。子实验三组同为零 goodput 增益，未达到 +10%。",
"MB2":"当前 native KV adapter 未提供主动预热、恢复或迁移动作。没有成本和状态读回，未运行。",
"MB3":"实例控制器的模型 URL 校验拒绝 Serve 路由。缺 1→2→1 Ready/排空实测及匹配设备时间的 Ray 调优基线。",
"MB4":"三类 Mod 尚未共同通过功能验收。独立 Mod 崩溃和重复动作已覆盖，完整混跑、隔离副本故障和协同增量未测。"}
mb0=None
if (D/"mb0-audit.json").is_file():
    from audit_mb0 import audit_mb0
    mb0=audit_mb0()
    low=[v["median_latency_change_pct"] for k,v in mb0["paired"].items() if k.startswith("low")]
    high=[v["median_goodput_change_pct"] for k,v in mb0["paired"].items() if k.startswith("high")]
    all_ok=all(b["completed"]==b["total"] for b in mb0["batches"])
    measured=all_ok and max(low)<=5 and min(high)>=-5
    mb["MB0"]=("实测性能阈值通过。" if measured else "实测性能阈值未通过。")+"独立容量校准、三卡交错重复、流式和非流式各两个负载点；完整正确性还需结合 G1。"
    gates["G4"]=["BLOCKED","普通聊天 MB0 实验和 MB1 子实验已执行，正式 MB1–MB4 矩阵不完整。","mb0-audit.json"]
e0=A/"mb3-e0"
elasticity=json.loads((e0/"e0scale02/audit.json").read_text())
study_file=e0/"mb3bench01/audit.json"
elastic_study=json.loads(study_file.read_text()) if study_file.exists() else None
gates["G3"]=["BLOCKED","限流排队与恢复已有实机记录。实例 Mod 外部容量动作、请求排空和 GPU 释放通过；主动 KV 复制和 Program 级安全排空仍缺。","controller-capabilities.json"]
mb["MB3"]="MB3-E0 双卡机制通过。两波多轮子实验对调优 Ray 的 goodput 持平，配对 GPU 秒增幅中位数 89.6%；完整 S1–S4 未验收。" if elastic_study else "MB3-E0 双卡机制通过。正式对照尚未复核。"
perf={}
for count in (4,12):
    for arm in arms:
        selected=[r for r in result["batches"] if r["count"]==count and r["arm"]==arm]
        item={}
        for field in ("makespan","ttft_p95","goodput","peak_kv","cache_hits","cache_queries","preemptions"):
            vals=[r[field] for r in selected if r[field] is not None]
            item[field]=dict(median=median(vals),min=min(vals),max=max(vals),values=vals) if vals else None
        perf[f"{count}/{arm}"]=item
summary=dict(classification="admission-only engineering preview",release=False,workload="open-loop three-turn bursts",source_commit="8eb363ba67559d3f672b64872931eb55a9d50de5",provider_commit="8475b05783f59ffe85c7faec7511b0b0d900f4af",workspace="admin/myc-ride-v01-four",application_url_during_run="http://127.0.0.1:18671/ride-v01-dual",application_state="removed",functional_gates=gates,performance_gates=mb,substudy=perf,ordinary_chat=mb0,**result)
summary.update(classification="Ray-native control plane engineering preview",instance_controller=dict(implementation_sha="8373135b4776d0f410c470c4041fa420692031ee",plugin_sha="696f6659683f7e0ad2a5e1a100a7f340aafbb918",wheel_fault_isolation=json.loads((e0/"actorsmoke05/audit.json").read_text()),mechanism=elasticity,performance=elastic_study,architecture="mb3-e0/architecture.svg",evidence="mb3-e0/e0scale02/effects.jsonl"))
framework_summary = A / "framework-v01/summary.json"
if framework_summary.exists():
    framework = json.loads(framework_summary.read_text())
    summary["programmable_control_plane"] = {key: framework[key] for key in ("framework_acceptance","policy_performance_acceptance","gates")}
    summary["programmable_control_plane"]["report"] = "framework-v01/report.html"
(A/"summary.json").write_text(json.dumps(summary,ensure_ascii=False,indent=2)+"\n")
fig,axes=plt.subplots(1,2,figsize=(8.7,3.4),layout="constrained")
for ax,field,ylabel in zip(axes,("makespan","ttft_p95"),("Batch makespan (s)","Time to first token, P95 (s)")):
    for i,(arm,label) in enumerate(zip(arms,("native vLLM","Ray default","RIDE off","RIDE throttle"))):
        x=[n+(i-1.5)*.15 for n in (4,12)]
        y=[perf[f"{n}/{arm}"][field] for n in (4,12)]
        line,=ax.plot(x,[v["median"] for v in y],marker="o",label=label)
        for x0,v in zip(x,y):
            ax.scatter([x0]*3,v["values"],color=line.get_color(),s=12,alpha=.45)
    ax.set(xticks=[4,12],xlabel="Programs offered in burst",ylabel=ylabel,ylim=(0,None))
    ax.grid(axis="y",alpha=.2)
axes[0].legend(fontsize=8)
fig.savefig(D/"burst.png",dpi=180)
def link(path,label):
    return f'<a href="{html.escape(prefix+path)}">{html.escape(label)}</a>'
def table(headers,rows):
    return "<table><tr>"+"".join("<th>"+h+"</th>" for h in headers)+"</tr>"+"".join("<tr>"+"".join("<td>"+str(t)+"</td>" for t in row)+"</tr>" for row in rows)+"</table>"
def section(title,body):return "<h2>"+title+"</h2>"+body
page=['<!DOCTYPE html><html lang="zh"><meta charset="utf-8"><title>9455 · RIDE v0.1 实机验收</title><style>body{font:16px/1.55 system-ui;color:#182830;max-width:1120px;margin:40px auto;padding:0 16px}h2{margin-top:2em}table{border-collapse:collapse;width:100%;font-size:14px}td,th{text-align:left;border-bottom:1px solid #ccd6dc;padding:6px}a{color:#145a86}img{max-width:100%}</style><h1>RIDE v0.1 实机验收 · 9455</h1><p>独立 Mod 能改变真实请求的放行行为。12 个 program 的子实验中，限流层三次均提高缓存命中并延长整批耗时。当前交付为工程预览。</p>']
if framework_summary.exists():
    page.append(section("Programmable Control Plane 四卡统一验收", "<p>限流层、KV 和 Instance 三个 Mod 接入同一 Runtime 和同一 Serve Application。工程判定 "+framework["framework_acceptance"]+"，策略收益判定 "+framework["policy_performance_acceptance"]+"。</p><a href='framework-v01/report.html'>统一时间线、四副本分流、长稳和 MB0 修复复测</a> · <a href='framework-v01/README.md'>复部署与 SDK</a>"))
page.append(section("Ray-native Instance Controller", "<img src='mb3-e0/architecture.svg' alt='控制面与推理数据流'><p>真实 Qwen 副本从 1 到 2 再回到 1。8 条流式请求分到两个副本，各生成 512 token。释放的 GPU 从 42,040 MiB 回到 1 MiB。两种 Ray 自定义策略分别通过 CPU 机制验证。</p><a href='mb3-e0/report.html'>两卡实验、性能图、故障隔离与原始记录</a> · <a href='mb3-e0/README.md'>SDK 与复部署</a>"))
page.append(section("实际运行路径", "<p>管理端 → RIDE Runtime → Ray Jobs → 模型应用与独立 Mod。双模型应用经 Ray Serve OpenAI ingress 调用两个 LLMServer。第三方 Mod 读取队列并提议 activate，执行器校验权限，限流层写入状态并返回回执。模型权重由 vLLM 加载。性能实验单独通过 Serve 应用 builder 构造四条对照路径。</p>"+link("wheel-lock.json","运行包 SHA256")+" · "+link("ride-v01-images-live.log","镜像摘要")+" · "+link("ride-v01-models.log","模型清单")+" · "+link("ride-v01-gpu-ids.log","GPU UUID")))
page.append(section("功能与性能门槛",table(["阶段","判定","证据与剩余项"],[(k,v[0],v[1]+" "+link(v[2],"原始记录")) for k,v in gates.items()])+table(["性能门槛","执行范围"],mb.items())))
page.append(section("可复部署的工作区入口","<p>见 <a href='../docs/guides/RIDE_V01.md'>部署说明</a>。双模型地址在作业内为 <code>http://127.0.0.1:18671/ride-v01-dual</code>。该应用已经卸载。</p>"+" · ".join(link("lifecycle-1204rc01-"+a+".json",a) for a in ["deploy","accept","remove"])))
if mb0:
    page.append(section("MB0 · 普通聊天与控制面开销","<p>单卡校准 24 个同时到达的普通请求，全部生成 512 输入 / 128 输出 token。容量按完成数除以整批耗时计算。三台卡独立测量 standalone vLLM、标准 Ray Serve，以及经 RIDE Runtime/Jobs 部署的同一标准 OpenAI ingress。三组均使用固定单副本。流式首 token 来自首个内容块，非流式只能观测端到端耗时。每批 12 个请求，45 秒端到端 SLO。低负载为校准容量的 0.3 倍，高负载为 0.8 倍。中位数取三台卡配对比值，负值表示耗时或 goodput 减少。</p>"+link("mb0-capacity-final.json","容量校准")+" · "+link("mb0-frozen.sha256","正式哈希")+" · "+link("mb0-audit.json","逐次测量、分母和流式时延")))
    page.append(table(["负载 / 模式","RIDE 对 Ray 三次端到端 P95 变化","中位数","goodput 变化中位数"],[(k,", ".join(f'{p["latency_change_pct"]:+.1f}%' for p in v["pairs"]),f'{v["median_latency_change_pct"]:+.1f}%',f'{v["median_goodput_change_pct"]:+.1f}%') for k,v in mb0["paired"].items()]))
    page.append(table(["主机","路径","工况","完成 / 到达","端到端 P95, ms","首 token P95, ms","goodput, 请求/s","原始记录"],[(r["host"],r["arm"],r["variant"],f'{r["completed"]}/{r["total"]}',f'{r["end_p95"]*1000:.0f}',f'{r["ttft_p95"]*1000:.0f}' if r["ttft_p95"] is not None else "不可观测",f'{r["goodput"]:.4f}',link(r["source"],"请求")) for r in mb0["batches"]]))
page.append(section("限流层与三条基线","<p>Qwen2.5-0.5B-Instruct，单副本、单 A6000，每个 program 三轮真实生成。每台卡在同一条固定 trace 上运行全部四组，三台按不同顺序运行。每组先测 4 后测 12，两个批次不重置缓存。输出预算 32 token；首轮目标 384、续轮增长 64，Act 为 0、0.25 或 1 秒。每个 program 的 deadline 为 45 秒，goodput 分母固定为 185 秒。P95 使用每批成功请求的 nearest-rank 分位数。短突发不等于固定并发持续压测。</p>"+link("study-frozen.json","预注册 manifest")+" · "+link("study-frozen.sha256","trace 哈希")+"<p><img src='"+prefix+"burst.png' alt='三次单卡突发实验的整批耗时与首 token P95，较低更好'></p>"))
page.append(table(["负载","路径","整批中位数 [范围], s","首 token P95 中位数 [范围], s","deadline goodput, program/s"],[(n,names[i],*[f'{v["median"]:.2f} [{v["min"]:.2f}, {v["max"]:.2f}]' for v in [perf[f"{n}/{a}"][k] for k in ("makespan","ttft_p95")]],f'{perf[f"{n}/{a}"]["goodput"]["median"]:.5f}') for n in (4,12) for i,a in enumerate(arms)]))
page.append("<p>四条路径全部在期限内完成。12 个 program 时，每组查询 18,684 个前缀 token。RIDE 无 Mod 命中 576–992 个，限流层命中 9,744–11,248 个。两条路径的抢占计数均未增加。三次限流实验都观察到峰值 10 个 program 暂停；结束时均清零。缓存复用改善，整批耗时和首 token 等待均变差。请求排队时间缺少逐请求分解，因而无法将全部耗时差归因于调度。Ray 默认入口的引擎指标未直接暴露。</p>")
page.append(section("逐次结果与原始分母",table(["卡","program","路径","完成","请求/失败","输入/输出 token","整批 / P95, s","命中/查询","峰值 KV","原始记录"],[(r["host"],r["count"],r["arm"],f'{r["completed"]}/{r["count"]}',f'{r["turns"]}/{r["failed_turns"]}',f'{r["input_tokens"]}/{r["output_tokens"]}',f'{r["makespan"]:.2f} / {r["ttft_p95"]:.2f}',f'{r["cache_hits"]:.0f}/{r["cache_queries"]:.0f}' if r["cache_queries"] else "未知",f'{r["peak_kv"]:.1%}' if r["peak_kv"] is not None else "未知",link(r["records"]+"requests.jsonl","请求")+" · "+link(r["records"]+"programs.jsonl","program")) for r in result["batches"]])))
page.append(section("Mod 注册和动作时间线",link("g2-r1/effects.jsonl","原始 API 读回、generation 与 Job 终态")+table(["距首个 Ready, s","事件"],[(f'{r["unix"]-result["mod_timeline"][0]["unix"]:.3f}',r["event"]) for r in result["mod_timeline"]])))
page.append(section("失败、反例与未完成项","<p>第一次四节点启动失败。工作区的第四卡落在 jm，指定的 tm3 缺席。双模型早期尝试遇到空路由表、启动命令及环境问题，后续独立部署成功。校准 a1 的上下文超过可用 KV，a2 限流客户端未释放 program，a3 脚本语法错误，a4 修复并重新校准。三轮流式取消探针均看见 Serve proxy 断连，但引擎 abort 计数没有增加。另做隔离对照，断开流的 512 token 请求实际只生成 1 个，前后两个完整请求各生成 128 个，模型恢复空闲。引擎计数可证明停止生成，abort 标签仍缺失。各次日志和负例均保留。长回放、真实 SWE 任务、四卡吞吐拐点和 60 分钟长稳不在这组数字的覆盖范围。</p>"+" · ".join(link(f,"日志 "+f.replace("ride-v01-","")) for f in sorted(p.name for p in D.glob("ride-v01-*.log")))))
page.append("<p><a href='summary.json'>机器可读汇总</a> · <a href='contract.yaml'>冻结契约</a> · <a href='audit_9455.py'>独立复核脚本</a></p></html>")
(A/"report.html").write_text("\n".join(page))
