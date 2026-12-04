"""Render release gates from recorded events and independent audits. Safe to run during collection."""
import html
import json
from pathlib import Path

d = Path(__file__).resolve().parent
trial = d / "framework05"
def load(path, default=None):
    return json.loads(path.read_text()) if path.is_file() else default
def table(headers, rows):
    return "<table><thead><tr>"+''.join(f"<th>{html.escape(x)}</th>" for x in headers)+"</tr></thead><tbody>"+''.join("<tr>"+''.join(f"<td>{html.escape(str(x))}</td>" for x in row)+"</tr>" for row in rows)+"</tbody></table>"
def section(title, content):
    return f"<section><h2>{title}</h2>{content}</section>"
def link(path,label):
    return f'<a href="{path}">{label}</a>'

events = [json.loads(l) for l in (trial/"events.jsonl").read_text().splitlines()]
samples = [r for r in events if r["event"]=="cache_sample"]
audit = load(trial/"audit.json",{})
fixed = load(d/"mb0-fixed.json",{})
old = load(d/"mb0-original-long-tail.json")
persistent = d/"frameworksvc01"
removal = load(persistent/"job.json",{})
service = load(persistent/"service-probe.json",{})
svc_rows = [json.loads(l) for l in (persistent/"events.jsonl").read_text().splitlines()] if (persistent/"events.jsonl").exists() else []
service_ok = bool(service.get("usage",{}).get("completion_tokens")) and removal.get("status")=="SUCCEEDED" and any(r["event"]=="removed" and not r["apps"] and r["available"]==4 for r in svc_rows)
# Functional/actuator gates and measured framework cost are different dimensions.
# Embed each independent artifact as a link even when the corresponding gate fails.
overhead = None
tails = []
if fixed:
    pairs = fixed["paired"]
    overhead = all(pairs[name]["median_latency_change_pct"]<=5 for name in ("low-stream","low-full")) and all(pairs[name]["median_goodput_change_pct"]>=-5 for name in ("high-stream","high-full")) and all(r["completed"]==r["total"] for r in fixed["batches"])
    for batch in fixed["batches"]:
        records = list(map(json.loads,(d/batch["source"]).read_text().splitlines()))
        tails.extend(dict(host=batch["host"],arm=batch["arm"],id=r["id"],seconds=r["end"]-r["dispatch"]) for r in records if r["end"]-r["dispatch"]>=30)
gates = dict(integration="PASS" if audit else "PENDING", service="PASS" if service_ok else ("BLOCKED" if (persistent/"transport.log").exists() else "PENDING"), ordinary_chat={None:"PENDING",True:"PASS",False:"FAIL"}[overhead])
framework = "PASS" if all(v=="PASS" for v in gates.values()) else ("FAIL" if "FAIL" in gates.values() else "INCOMPLETE")
summary = dict(release=load(d/"release.json"), framework_acceptance=framework, profile="9455 dedicated four-A6000 workspace; quiescent single-replica APC invalidation", gates=gates,
               policy_performance_acceptance="NOT PASSED", original_long_requests=len(old), corrected_long_requests=tails if fixed else None,
               ordinary_chat=fixed.get("paired"), audit=audit, service_probe=service)
(d/"summary.json").write_text(json.dumps(summary,ensure_ascii=False,indent=2)+"\n")
page = ['<!doctype html><html lang="zh"><meta charset="utf-8"><title>RIDE v0.1 四卡工程验收</title><style>body{font:16px/1.6 system-ui;color:#203046;max-width:1140px;margin:2rem auto;padding:0 1rem}table{border-collapse:collapse;width:100%}th,td{text-align:left;border-bottom:1px solid #ccd6da;padding:5px}a{color:#126287}section{margin:2rem 0}img{max-width:100%}code{overflow-wrap:anywhere}</style><h1>RIDE v0.1 · Programmable Control Plane</h1>']
page.append(f"<p><b>Framework Acceptance · {framework}</b>　<b>Policy Performance Acceptance · NOT PASSED</b></p>")
page.append(table(["工程门槛","状态"],gates.items()))
page.append(section("实际部署与接口",'<img src="architecture.svg" alt="Request、KV、Instance 三个 Ray Job 与同一 Serve 模型应用"/><p>'+link("README.md","部署、验收、卸载与 SDK")+ " · "+link("release.json","版本和 wheel 摘要")+" · "+link("contract.json","冻结协议")+" · "+link("framework05/executed.py.gz","Ray 收到的完整作业源码")+"</p>"))
identity=next(r for r in events if r["event"]=="identity")
page.append("<p>Ray 2.60.0 · Qwen2.5-0.5B-Instruct · 4 × RTX A6000。实际应用 <code>"+html.escape(identity["application"])+"</code>，模型部署 <code>"+html.escape(identity["deployment"])+"</code>。</p>")
page.append(table(["资源","最初的 Ray Job ID"],identity["jobs"].items()))
page.append(section("控制动作时间线",table(["距第一个 Ready（秒）","事件","系统反馈"],[(f'{r["unix"]-events[0]["unix"]:.1f}',r["event"],r.get("resource") or (str(r["readback"]["ready"])+" 个 Ready" if r["event"]=="capacity" else r.get("status",""))) for r in events if r["event"] not in ("chat","soak","cache_sample")])+link("framework05/events.jsonl","完整读回与每一轮生成")+" · "+link("framework05/ray.log","Ray 日志")+" · "+link("verify.py","独立复核程序")))
page.append(section("主动 KV 动作",table(["前缀探针","本次实际命中 token"],[(r["index"],r["hits"]) for r in samples])+"<p>冻结工作负载在独占的单个副本上重复发送同一前缀。第二、三次探针之间，具名 KV Actor 经 Serve 调用 vLLM 重置缓存。计数来自引擎的 prefix_cache_hits_total 和 prefix_cache_queries_total。此机制不覆盖多副本 KV 迁移。</p>"))
if audit:
    page.append(section("模型副本分流与持续运行",table(["Ready 副本","head 的 32 个请求","四个节点的 16 个请求"],[(k,v["head"],v["distributed"]) for k,v in audit["distribution"].items()])+f'<p>持续 {audit["soak_seconds"]:.1f} 秒，{audit["soak_programs"]} 个三轮 Program，实际生成 {audit["soak_output_tokens"]} 个 token。最大探测间隔 {audit["max_heartbeat_gap_s"]:.1f} 秒。各轮显式 release，每次 Act 等待 1 秒。三次故障隔离分别覆盖 KV Actor 被杀、Instance Job 被停止、限流层 Job 被停止。每次退出后均从模型入口验证真实生成，再由 Runtime 独立重启该 Mod。</p>'+link("framework05/audit.json","复核输出")+" · "+link("framework05/independent-readback.json","独立 Job 的实时读回")+" · "+link("framework05/gpu-inventory.json","各节点物理 GPU UUID")+" · "+link("framework05/replica-access.json","各模型副本的原始访问日志")))
page.append(section("MB0 普通 Chat 长尾","<p>修复前，三台卡共出现 "+str(len(old))+" 个耗时至少 30 秒的请求。tm1 首次请求客户端耗时 39.27 秒，ingress 为 39.27 秒，LLMServer 为 1.80 秒。旧探测在模型 catalog 可读时即放行。新探测同时要求所属 Application RUNNING、每个 Deployment HEALTHY、有实际 RUNNING 副本且模型列表正确。保持到达时间、token 数、45 秒 SLO 和原始分母。</p>"+link("mb0-original-long-tail.json","原请求与服务端日志行号")))
if fixed:
    if (d/"mb0-latency.png").exists():
        page.append('<img src="mb0-latency.png" alt="修复前后普通 Chat 的全部到达延迟分布，虚线为 30 秒">')
    page.append("<p>重测 36 批、432 个到达，至少 30 秒的请求 "+str(len(tails))+" 个。低负载按端到端 P95 中位变化 ≤5% 验收，高负载按期限 goodput 损失 ≤5% 验收。</p>")
    page.append(table(["工作负载","三次端到端 P95 变化","P95 变化中位数","goodput 变化中位数"],[(k,", ".join(f'{x["latency_change_pct"]:+.2f}%' for x in v["pairs"]),f'{v["median_latency_change_pct"]:+.2f}%',f'{v["median_goodput_change_pct"]:+.2f}%') for k,v in fixed["paired"].items()])+link("mb0-fixed.json","所有逐次值、失败与原始分母"))
if service:
    page.append(section("独立复部署与卸载", "<p>使用服务模式重新部署，向限流层发送普通客户端请求；模型实际生成 "+str(service["usage"]["completion_tokens"])+" 个 token，随后显式释放 Program 并定向卸载。</p>"+link("frameworksvc01/service-probe.json","客户端生成与释放回执")+" · "+link("frameworksvc01/events.jsonl","注册、就绪、授权启用和卸载时间线")+" · "+link("frameworksvc01/job.json","Ray 终态")))
page.append(section("策略收益与保留的反例","<p>此前 MB1 的 12 Program 突发中，限流层提高缓存命中，三次整批时间都变长，期限 goodput 增量为 0%。MB3 两波负载中，弹性策略的期限 goodput 增量也为 0%，配对预留 GPU 秒上升 89.6%。本次主动缓存失效只验机制，尚无 KV 策略的性能对照。</p>"+link("../report.html","历史基线和逐次结果")+" · "+link("../mb3-e0/report.html","MB3 扩缩容与性能对照")))
if not service_ok and (persistent/"transport.log").exists():
    page.append(section("服务模式二次部署","<p>验收模式的完整部署、请求和自动回收均已执行。服务模式的独立部署在传输期间遭遇校园网 SSH 超时；单独的持续服务和定向卸载尚缺同一运行的完整回执。</p>"+link("frameworksvc01/transport.log","工作区路由与错误")))
page.append(section("原规格 G0–G5 的覆盖",table(["门槛","本次增量及边界"],[
    ("G0","固定发布物、模型、设备和隔离工作区；部署及回收以最终作业回执为准。"),
    ("G1","既有双模型、流式、未知模型与取消对照；本次补充同一模型四副本分流。双模型和四副本来自两次独立运行。"),
    ("G2","既有第三方 Mod 实机改变行为；本次三个官方 Mod 统一注册，按资源版本执行，并分别启停。"),
    ("G3","单副本主动清空缓存、真实放行和请求级排空已覆盖。Program 级排空及跨副本主动迁移未验证。"),
    ("G4","保留 MB1、MB3 的性能负例，完整科研矩阵未完成。"),
    ("G5","本次长稳期间三个 Mod 在线，真实多轮 Program 经限流层生成；扩缩容和 KV 动作在同一运行的长稳前执行。原规格完整混合负载仍缺。")])))
page.append(section("试跑、失败和范围","<p>framework01 试跑验证了请求放行、缓存失效与四副本 Ready；32 个 head 请求落在同一个副本。操作方提前卸载该运行，Ray 标记 FAILED。framework02、framework04 未确认提交成功，framework03 在重复运行形成前停止。正式运行删除模型、回收四个 GPU 槽位之后，隔离集群进程在 SIGTERM 期间向 GCS 发出节点排空通知超时，Ray 随即执行本地进程退出，外层 Job 为 SUCCEEDED。此条节点退出日志与模型的请求级排空分别保留。保留 9455 的模型、镜像和私有工作区限制。副本排空只保证请求级语义；跨 Program 的状态安全和迁移仍待验证。</p>"+link("framework01/events.jsonl","试跑事件")+" · "+link("framework01/job.json","终态")))
page.append('<p>'+link("summary.json","机器可读判定")+"</p></html>")
(d/"report.html").write_text("\n".join(page))
