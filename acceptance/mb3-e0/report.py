"""Generate the MB3 appendix from audited trials and source evidence."""
import html
import json
from pathlib import Path
from statistics import median

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

d=Path(__file__).resolve().parent
run=d/"mb3bench01"
read=lambda p: json.loads(p.read_text())
e0=read(d/"e0scale02/audit.json")
audit=read(run/"audit.json")
events=list(map(json.loads,(run/"effects.jsonl").read_text().splitlines()))
raw={e["data"]["result"]["label"]:e["data"] for e in events if e["event"]=="trial"}
armed=["fixed1","fixed2","native","ride"]
names=["Fixed ×1","Fixed ×2","Ray tuned","RIDE"]
colors=["#8a99ac","#576b82","#2a66a3","#0f8570"]
groups=[[r for r in audit["formal"] if r["arm"]==a] for a in armed]
fig,axes=plt.subplots(1,3,figsize=(11,3.5),layout="constrained")
for ax,metric,title in zip(axes,["goodput","gpu_seconds","p95"],["Deadline goodput (Program/s)","Reserved GPU time (GPU·s)","Program latency P95 (s)"]):
    values=[[row[metric] for row in group] for group in groups]
    for n,(series,color) in enumerate(zip(values,colors)):
        ax.scatter([n-.09,n,n+.09],series,color=color,s=32)
        ax.hlines(median(series),n-.25,n+.25,color=color,lw=2.5)
    ax.set(xticks=range(4),xticklabels=names,ylabel=title,ylim=(0,None))
    ax.tick_params(axis="x",labelrotation=18)
    ax.grid(axis="y",alpha=.22)
    ax.spines[["right","top"]].set_visible(False)
fig.savefig(d/"performance.png",dpi=155)
plt.close(fig)


def table(header,rows):
    esc=lambda v:html.escape(str(v))
    return "<table><thead><tr>"+"".join("<th>"+esc(h)+"</th>" for h in header)+"</tr></thead><tbody>"+"".join("<tr>"+"".join("<td>"+esc(v)+"</td>" for v in row)+"</tr>" for row in rows)+"</tbody></table>"


def show(group,k):
    vs=[r[k] for r in group]
    return f"{median(vs):.3f} [{min(vs):.3f}, {max(vs):.3f}]"


comparison=audit["comparisons"]["native"]
aggregate=table(["策略","期限内 / 总到达","Program/s 中位数 [范围]","GPU 秒中位数 [范围]","Program P95 秒中位数 [范围]","首 token P95 秒 [范围]","整批秒 [范围]"],[
    [name,f'{sum(r["on_time"] for r in g)} / {sum(r["arrivals"] for r in g)}',*[show(g,k) for k in ("goodput","gpu_seconds","p95","ttft_p95","batch_seconds")]] for name,g in zip(names,groups)])
per_run=table(["试验","种子","期限内/到达","失败 Program","请求","输入/输出 token","GPU 秒","P95 秒","最大目标/Ready"],[
    [r["label"],r["seed"],f'{r["on_time"]}/{r["arrivals"]}',r["failed_programs"],r["requests"],
     f'{r["input_tokens"]}/{r["output_tokens"]}',f'{r["gpu_seconds"]:.2f}',f'{r["p95"]:.2f}',f'{r["target_peak"]}/{r["ready_peak"]}'] for r in audit["formal"]])
mechanism=table(["正式组","首次观测 2 Ready (s)","最后输出 (s)","已预留且未 Ready 的 GPU 秒"],[
    [r["label"],f'{r["first_two_ready_seconds"]:.2f}' if r["first_two_ready_seconds"] is not None else "窗内未见",
     f'{r["last_output_seconds"]:.2f}',f'{r["reserved_gpu_seconds_without_ready"]:.2f}']
    for r in audit["formal"] if r["arm"] in ("native","ride")])
cal=table(["目标 ongoing requests","缩容延迟 s","期限内/到达","GPU 秒","P95 秒"],[
    [*r["parameters"],f'{r["on_time"]}/{r["arrivals"]}',f'{r["gpu_seconds"]:.2f}',f'{r["p95"]:.2f}'] for r in audit["calibration"]])
timeline=[json.loads(l) for l in (d/"e0scale02/effects.jsonl").read_text().splitlines()]
times={e["event"]:e["t"] for e in timeline}
detail=table(["秒，相对扩容回执","独立观察"],[[f'{times[k]-times["up"]:.2f}',v] for k,v in [
    ("initial","1 Ready"),("up","扩容动作 ACCEPTED"),("two","2 Ready"),("down","缩容动作 ACCEPTED"),
    ("streams","8 条流全部完成"),("one","1 Ready"),("gpu_release_sample","被释放 GPU 显存回落"),
    ("stopped","Mod Job STOPPED"),("after_exit","原应用继续生成 16 token")]])
body=f"""<!doctype html><html lang="zh"><meta charset="utf-8"><title>RIDE · Ray-native Instance Controller 实机验收</title>
<style>body{{font:16px/1.6 system-ui,sans-serif;color:#1a2a38;max-width:1060px;margin:40px auto;padding:0 18px}}img{{width:100%}}th,td{{text-align:left;padding:7px;border-bottom:1px solid #d5dfe8}}table{{border-collapse:collapse;width:100%;font-size:14px}}a{{color:#145c91}}h2{{margin-top:2em}}</style>
<h1>Ray-native Instance Controller 实机验收</h1>
<p>9455 工作区，两张 A6000，Ray 2.60.0，Qwen2.5-0.5B-Instruct。MB3-E0 机制通过。两波三轮负载下，相对调优 Ray 的配对中位数为 goodput {(comparison["goodput_ratio"]-1)*100:+.1f}%，预留 GPU 秒 {(comparison["gpu_ratio"]-1)*100:+.1f}%。完整 MB3 的四种负载仍未验收。</p>
<img src="architecture.svg" alt="Ray Jobs、RIDE SDK、Ray Serve 控制面及模型副本关系">
<p><a href="README.md">三种机制、SDK 与部署/卸载入口</a> · <a href="source-identity.json">安装包、源码与提交身份</a> · <a href="e0policy02/effects.jsonl">两种自定义 autoscaling policy 实机回执</a></p>
<h2>真实副本、请求与故障隔离</h2>{detail}
<p>两个副本分别完成 4 条流，每条 512 token。被释放的设备 {e0["victim_gpu"]} 显存为 1 → 42,040 → 1 MiB。容量 API 只指定副本数，内部 scheduler 选择被释放的副本。退出回调与请求级排空无法证明等待工具返回的 Program 可以恢复。在同一应用再启动第二个 Mod Job，Ray 返回 ActorAlreadyExistsError，原 writer 保持目标容量 1。拒绝冲突配置的记录、Actor 和副本身份均在原始数据内。</p>
<p><a href="e0scale02/effects.jsonl">时间戳、GPU 及动作回执</a> · <a href="e0scale02/ray.log">逐副本访问日志</a> · <a href="actorsmoke05/effects.jsonl">wheel 正常入口的崩溃、重启及按 Job ID 停止</a> · <a href="actorsmoke05/audit.json">故障前后同一副本的三个请求 ID</a></p>
<h2>固定容量、调优 Ray 与独立实例策略</h2>
<p>检验独立策略能否在相同 SLO 保持 goodput 并节省预留 GPU 时间。每条 trace 有 24 个 Program，分两波到达，每个三轮。Act 间隔 1、3 或 6 秒。统一 30 秒 Program deadline，70 秒统计窗。各策略均测量实际 Ray 预留 GPU 数的时间积分，包含副本启动阶段；初始应用部署在测量窗之前。每种策略运行三次，每个种子四种策略各运行一次，顺序预先交错。</p>
{aggregate}<img src="performance.png" alt="四种策略三次重复的 goodput、GPU 秒和 P95；线表示中位数">
<p>每臂最多 24/70 = 0.343 Program/s；到达数限制了此负载所能观察到的 goodput。请求观测中间件在四组一致。当前 RIDE 策略根据在途 HTTP 请求决策，Act 中的 Program 未计入需求。完整 S1–S4、规模更大的模型、真实 SWE 和 KV 状态恢复不在本组覆盖范围。</p>
<h2>逐次值与原始分母</h2>{per_run}
<h2>扩容是否赶上请求</h2>{mechanism}<p>时间从测量窗起点计算，Ready 时间为采样首次观察；最后输出来自客户端最后一个内容块。预留但未 Ready 的 GPU 秒由两条实际时间序列之差积分。</p>
<h2>独立校准</h2>{cal}
<p>原生参数按期内完成数、GPU 秒、P95 依次排序。胜出参数 {audit["chosen"]} 用于全部正式原生对照。正式种子与校准种子独立。参数搜索仅覆盖这里列出的六组。</p>
<h2>失败记录与复核</h2>
<p>首轮 E0 在逻辑 GPU 释放后只采样一次，物理显存仍占用；第二轮持续实测到回落。CPU 策略首轮提交成功后尝试解析空响应体失败。第一次 wheel 测试在 Dashboard 尚未报告 Ready 副本时记录了空列表；后续轮次等待副本身份后复核。隔离集群退出时曾报告 GCS 节点排空超时，模型应用卸载、存活时的 fault isolation 与外层作业退出有独立记录。</p>
<p><a href="e0scale01/effects.jsonl">首次 GPU 采样</a> · <a href="e0policy01/ray.log">首次策略探针</a> · <a href="actorsmoke01/effects.jsonl">首次 wheel 探针</a> · <a href="contract.md">统计口径</a> · <a href="bench-plan.json">冻结 manifest</a> · <a href="mb3bench01/effects.jsonl">原始 Program、请求、GPU 时间序列与策略动作</a> · <a href="mb3bench01/audit.json">独立重算与配对比值</a> · <a href="mb3bench01/job.json">Ray Job 终态</a> · <a href="mb3bench01/ray.log">Serve 日志</a></p></html>"""
(d/"report.html").write_text(body)
