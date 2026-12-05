"""Build a portable report for the specific blocked candidate from retained evidence."""
import html
import json
from pathlib import Path
from verify import PROD, ROOT, digest, read

contract = read(PROD / "ACCEPTANCE.yaml")
old = read(PROD / "review/evidence/prior-recomputed.json")
notes = {
    "P1":"真实 CPU Ray Jobs 验证了 Mod 重启、动作重放、错误写者与过期 Job ID；三类官方 Mod 在当前 GPU 候选上共存待验。",
    "P2":"CPU 真实 Ray Job 已依次加载 Core rc1→rc2→rc1，独立 Job 全程存活。已提供带版本锁和所有权检查的操作入口。目标工作区未返回 Ray Dashboard 版本，持续服务、升级回滚及逐卡释放待验。",
    "P3":"历史单入口的 32 次请求全部落在同一副本。同机两个真实 Ray CPU 节点的 48 次单入口请求在关闭本地优先后分为 24/24。须用真实模型校准 1、2、4 副本容量。",
    "P4":"已有四卡实验证实请求放行、引擎清空和副本数变化。新版互斥、细粒度前缀复制和第三方 Mod 的同场实机执行均待验。",
    "P5":"历史长稳 3611 秒内有 225 个轮次，期间控制动作数为零。新的持续混跑与故障注入尚未执行。",
    "P6":"当前候选没有真实饱和校准、冻结后的负载及正式交错对照。保留旧版本高负载流式退化。",
    "P7":"在本机 Ray 2.60 上看到了真实 Serve Actor、PID、节点与告警恢复。GPU、Program、动作到真实模型日志的完整关联待验。",
    "P8":"第三方 wheel 在干净 CPU 环境中完成实际装卸、注册和重启。当前候选目标集群上的模型行为待验。",
    "P9":"本地发布候选和复核材料可归档。生产标签、全链路清场及最终在线实例须在真实验收后完成。"}
references={"P1":"review/evidence/rc2-audit.json","P2":"deployment/evidence/access-02.json","P3":"review/evidence/prior-recomputed.json",
"P4":"review/FINDINGS.md","P5":"review/evidence/prior-recomputed.json","P6":"serving/protocol.json","P7":"evidence/p7-live-cpu.json",
"P8":"review/evidence/rc2-uninstall/events.jsonl","P9":"candidate-lock.json"}
def write_json(path,data):
    path.write_text(json.dumps(data,ensure_ascii=False,indent=2)+"\n")
def esc(s):
    return html.escape(str(s))
def anchor(p):
    return f'<a href="{esc(p)}">{esc(p)}</a>'
files = {}
for directory in ("evidence","review/evidence","deployment/evidence","serving"):
    for p in sorted((PROD/directory).rglob("*")):
        if p.is_file() and p.suffix in (".json",".jsonl",".log",".sha256",".whl"):
            files[str(p.relative_to(ROOT))]=digest(p)
gates={}
for k,spec in contract["checks"].items():
    status="NOT RUN" if k=="P6" else "BLOCKED"
    gates[k]=dict(status=status, scope="final qualification on locked hardware", explanation=notes[k],
                  assertions=[dict(criterion=c,status=status,evidence="production/"+references[k]) for c in spec["assertions"]])
ledger=dict(contract_sha256=digest(PROD/"ACCEPTANCE.yaml"),gates=gates,release="INCOMPLETE",files=files,
            decisions={"Framework Production Readiness":"BLOCKED","Serving Reliability":"BLOCKED",
                       "Developer Experience":"CPU software lifecycle verified; real candidate cluster BLOCKED",
                       "Policy Performance":"NOT RUN on current candidate"},live_service=None,
            software_observations=[
                dict(check="third_party_job_restart_physical_uninstall",status="PASS",scope="CPU Ray 2.60 and mock model",evidence="production/review/evidence/rc2-uninstall/events.jsonl"),
                dict(check="ready_and_clearance",status="PASS",scope="CPU Ray Serve Echo",evidence="production/evidence/p7-live-cpu.json"),
                dict(check="second_cancel_rc3",status="FAIL",scope="CPU synthetic stream on installed wheel",evidence="production/review/evidence/rc3-cancellation.json"),
                dict(check="second_cancel_rc4",status="PASS",scope="CPU synthetic stream on installed wheel",evidence="production/review/evidence/rc4-fence.json"),
                dict(check="prefix_copy_source_retention_and_target_lookup",status="PASS",scope="original KV backend with wire fixture",evidence="production/review/evidence/rc4-prefix-tests.log"),
                dict(check="candidate_target_deploy",status="BLOCKED",scope="target 9455",evidence="production/deployment/evidence/deploy-attempt.log")])
site = PROD/"alternatives/9460"
site_state = read(site/"summary.json")
if site_state["contract_sha256"] != ledger["contract_sha256"]:
    raise ValueError("9460 evidence uses another contract")
ledger["current_target"] = {"site": "9460", "contract_sha256": site_state["contract_sha256"],
                            "gates": site_state["gates"], "summary": "production/alternatives/9460/summary.json"}
site_inputs = [
    "summary.json", "study/mixed-evidence/first-formal-audit.json",
    "study/mixed-evidence/metrics4-final-independent.json", "study/mixed-evidence/metrics4-final-turns.json",
    "study/mixed-evidence/metrics4-reliability.svg", "study/mixed-evidence/metrics6cross-independent-handoff.json",
    "control/evidence/recovered-9460/metrics6cross/handoff-ttft.svg",
    "control/evidence/recovered-9460/p8-uninstalled.json", "release/compatibility/installed.json",
    "study/mixed-evidence/metrics6cross-final-independent.json", "study/mixed-evidence/metrics4-6-paired.json",
    "study/mixed-evidence/metrics4-6-paired.svg", "study/mixed-evidence/metrics6cross-victim-matched.json",
    "control/evidence/recovered-9460/metrics6cross/p7-mixed-inspector.jsonl",
    "study/mixed-evidence/metrics6cross-final-join.json",
    "recovery/generation3/graph6/stock-calibration-windows.json",
    "recovery/generation3/graph7/freeze-receipt.json","recovery/generation3/graph7/first-four-independent.json",
    "audit/request7/native-result.json","audit/request7/wheel-review.json",
    "qualification7/evidence/independent-interruption.json","qualification7/evidence/independent-workload.json",
    "qualification7/evidence/paired6-7.json","qualification7/evidence/independent-ingress-fault.json",
    "qualification7/evidence/paired6-7.svg","qualification7/evidence/independent-p8.json","qualification7/evidence/p8-uninstalled.json","qualification7/evidence/for-p6-owner.json",
    "recovery/generation3/graph6/retired.json",
    "recovery/generation3/graph6/frozen.json","recovery/generation3/graph6/freeze-receipt.json",
    "recovery/generation3/graph6/observation/first-window.json",
    "recovery/generation3/graph6/stock-graph-probe/graph-replay.json",
    "release/evidence/maintenance6/release-audit.json",
    "release/compatibility/platform/installed.json","release/compatibility/platform/resolver-current.log",
    "recovery/generation3/metrics6-unbracketed-release.json",
    "recovery/generation3/metrics6-qualification/eager-calibration.png",
    "audit/adjudication.json","audit/official-mods.json","recovery/generation3/metrics6-p4-observation/independent.json",
]
for item in site_inputs:
    path = site/item
    files[str(path.relative_to(ROOT))] = digest(path)

def embedded_figure(filename):
    import base64
    content = base64.b64encode((site/filename).read_bytes()).decode("ascii")
    media_type = {'.svg': 'image/svg+xml', '.png': 'image/png'}[Path(filename).suffix]
    return f'<img style="width:100%;height:auto" alt="9460 实机观测" src="data:{media_type};base64,{content}">'

def mixed_row(label, item):
    data = read(site/item)
    types = data["task_outcomes"]
    return (f'<tr><th>{label}</th><td>{data["recorded_tasks"]}</td>'
            f'<td>{types["chat"].get("completed",0)}</td><td>{types["program"].get("completed",0)}</td>'
            f'<td>{data["failed_tasks"]}</td><td>{data["successful_minutes"]}/60</td><td>{data["status"]}</td></tr>')

current_rows = "".join(mixed_row(v, p) for v,p in [(".1",site_inputs[1]),(".4",site_inputs[2]),(".6","study/mixed-evidence/metrics6cross-final-independent.json"),(".7","qualification7/evidence/independent-workload.json")])
site_gates = "".join(f"<tr><th>{esc(k)}</th><td>{esc(v['status'])}</td></tr>" for k,v in site_state["gates"].items())
write_json(PROD/"EVIDENCE.json",ledger)
graph=(ROOT/"acceptance/framework-v01/architecture.svg").read_text()
graph=graph[graph.index("<svg"):]
rows=[]
for group,values in old["ordinary_chat_p95_vs_ray"].items():
    nums=[*values["paired_pct"],values["median_pct"]]
    rows.append("<tr><th>"+esc(group)+"</th>"+"".join(f"<td>{x:+.2f}%</td>" for x in nums)+"</tr>")
chart_rows=[]
for i,(label,group) in enumerate(old["ordinary_chat_p95_vs_ray"].items()):
    value=group["median_pct"]
    y=38+i*35
    x=260+value*6
    chart_rows.append(f'<text x="12" y="{y+5}">{esc(label)}</text><path d="M260 {y}H{x}" stroke="#207990" stroke-width="12"/><text x="{x+7}" y="{y+5}">{value:+.2f}%</text>')
chart='<svg viewBox="0 0 560 165" role="img" aria-label="旧版四种负载下的端到端 P95 中位数变化"><path d="M260 12V159" stroke="#8399aa"/>'+''.join(chart_rows)+'</svg>'
sections="".join(f"<details><summary>{k} · {v['status']} {notes[k]}</summary><ol>"+ "".join(f"<li>{esc(a['criterion'])} — {a['status']}</li>" for a in v["assertions"])+f"</ol>{anchor(references[k])}</details>" for k,v in gates.items())
links="".join(f"<li>{anchor(str(Path(p).relative_to('production')))} <code>{h[:16]}</code></li>" for p,h in files.items())
(PROD/"report.html").write_text(f"""<!doctype html><html lang="zh"><meta charset="utf-8"><meta name="viewport" content="width=device-width"><title>RIDE 生产验收</title>
<style>body{{max-width:1100px;margin:3rem auto;padding:0 1.2rem;font:16px/1.65 system-ui;color:#182838}}h1,h2{{line-height:1.25}}table{{border-collapse:collapse}}th,td{{padding:.35em 1em;border-bottom:1px solid #bac6ce;text-align:left}}details{{padding:.5em 0}}summary{{cursor:pointer}}a{{color:#075b8b}}svg{{max-width:100%;height:auto}}pre{{overflow:auto;background:#f1f4f5;padding:1em}}code{{overflow-wrap:anywhere}}</style>
<h1>RIDE 内部生产发布验收 · 9460</h1>
<p><strong>INCOMPLETE</strong>。四张 Ascend 910B2 分布在两台物理机。实机采用独占的 Ray 2.60.0、0.5B 与 7B 双模型，冻结合同 SHA-256 为 <code>{esc(site_state["contract_sha256"])}</code>。表内 FAIL 保留完整分母；跨主机交接专项与正式性能分开核验。</p>
<h2>正式混跑</h2><table><tr><th>限流层</th><th>到达</th><th>Chat 完成 / 999</th><th>Program 完成 / 998</th><th>失败</th><th>有成功生成的分钟</th><th>严格门槛</th></tr>{current_rows}</table>
<p>.4 的 33 个失败包括 25 次三轮生成后的释放冲突、6 次 Chat HTTP 500 和 2 次流截断。另行验证的 .6 副本交接专项中，两入口 225 次实际生成均完成，个别请求等待新副本指标超过三秒。</p>
<p>.6 在相同 trace 上完成 1,996 个任务。一个正在流式生成的 Program 随故障注入失去副本，剩余两轮未发出。3,991 次实际模型请求中 3,990 次完整生成，限流层漏记了该截断。</p>
{embedded_figure("study/mixed-evidence/metrics4-6-paired.svg")}
{embedded_figure(site_inputs[4])}
{embedded_figure(site_inputs[6])}
<h2>部署与运维</h2><p>基线、升级、回滚及默认服务四次部署共完成 16 次双模型推理，外部 Coder 用户路径另外通过两次实际调用。定向停止后，四卡均释放，外层 KubeRay 工作区保持运行。P2.2–P2.4 通过，P2.1 的干净安装仍因包依赖冲突阻塞。</p>
<h2>四卡扩缩</h2><p>1→2→4→1 个 Ready 副本；16/16 条真实流各生成 512 个 token。分流为 5、3、5、3 条，三个待退副本上的 5 条流全部完成。四个设备驱动进程表确认释放。P6 单独测量 1、2、4 副本的可持续吞吐和尾延迟。</p>
<h2>原生 eager 性能校准</h2><p>最低每秒 0.5 个请求，三种原生配置各自完成 60/60，达到 5 秒 SLO 的均为 0/60。默认、调优、带指标采集的原生配置的端到端 P95 分别为 7.310、7.174、7.053 秒。未取得基准速率，正式原合同对照尚无窗口。</p>
{embedded_figure("recovery/generation3/metrics6-qualification/eager-calibration.png")}
<p>独立的图执行候选在每秒 0.5 个请求时 60/60 按时，原生默认路由端到端 P95 由 7.310 秒降至 1.477 秒。原生默认及调优路由的独立校准分别在每秒 4、8 个请求处首次不达标。这些结果量化了引擎执行方式和校准范围，正式四组对照另行计数。</p>
<p>正式矩阵的基准速率已冻结在 4 请求/秒。原生单副本首窗 144/144 按时，端到端 P95 为 1.543 秒。旧版 .6 已封存 7/324 个主窗，附加对照 0/162；限流层首窗 144 次成功生成中，0 次通过原生副本 ID 匹配。P6 该候选 FAIL，策略收益待定。</p>
<p>后继 .7 的请求追踪独立专项已通过。客户端 144/144 个流与原生 LLMServer 的 144 次完成逐一对应。策略收益仍需同一候选的完整性能对照。</p>
<p>在同一 .7 应用的 7B 模型输出首个 token 后，强制终止其副本。客户端流中断，限流层在线状态和 SQLite 均记录 1 个结果未知的请求，在途数回到 0；新副本在另一次请求中生成 12 个 token。原流计为失败。{anchor("alternatives/9460/qualification7/evidence/independent-interruption.json")}</p>
<p>.7 正式混跑完成 61 分钟，1,997 个任务均有终态，六次控制动作均有独立效果证据。与 .6 相同，999 个 Chat 全部完成，998 个 Program 中有一个在首轮中断，余下两轮未发出。3,991 次实际请求含 3,990 条完整生成。同一请求、模型副本和 ActorDiedError 已在原生异常日志中匹配。严格长稳判定 FAIL。{anchor("alternatives/9460/qualification7/evidence/paired6-7.json")}</p>
{embedded_figure("qualification7/evidence/paired6-7.svg")}
<p>.7 同代的独立第三方 Mod 完成实机装卸，物理卸载后模型继续生成 16 个 token。定向卸载应用后，四张卡的驱动进程表均已确认释放，四卡随后交给 P6。{anchor("alternatives/9460/qualification7/evidence/independent-p8.json")} · {anchor("alternatives/9460/qualification7/evidence/p8-uninstalled.json")} · {anchor("alternatives/9460/qualification7/evidence/for-p6-owner.json")}</p>
<p>.7 正式性能矩阵以每秒 4 个请求为基准，首组四臂各 144 条全部按时。每秒 1.2 个请求时，原生与限流层的首 token P95 分别为 130 和 192 毫秒，端到端 P95 为 1.573 和 1.553 秒。当前样本为单种子、单副本，策略收益仍待完整验收。{anchor("alternatives/9460/recovery/generation3/graph7/first-four-independent.json")}</p>
<h2>9460 逐项判定</h2><table><tr><th>合同项</th><th>完整门槛</th></tr>{site_gates}</table>
<p>第三方 Mod 已在同一 Runtime 通过重启、动作去重和物理卸载后的真实模型调用。生产依赖仍有冲突。当前候选、已完成的子项和原件见 {anchor('alternatives/9460/report.html')}。实验值按 NPU 秒与物理节点记录，9455 的 A6000 历史结果单列。</p>
<h2>9455 历史资格快照</h2><p>以下状态对应旧候选及旧硬件。</p>
<h2>发布判定</h2><ul>{''.join(f'<li>{esc(k)} — {esc(v)}</li>' for k,v in ledger['decisions'].items())}</ul>
<h2>系统和支持边界</h2><p>原四卡部署的组件与数据流如下。候选复用这一结构，增加了经过鉴权的管理写入口和可选的 KV 清空互斥。Ray Jobs 管理 Controller，Actor 保存运行态，SDK 检查动作权限与版本，Ray Serve 管理 LLMServer 副本，vLLM-HUST 执行生成。普通 Chat 默认关闭实验策略。</p>
{graph}<p>目标为 Linux x86_64、9455 四张 RTX A6000、独立 Ray 2.60.0、Qwen2.5 0.5B 与 7B。源与目标前缀复制需要显式绑定、可返回真实状态的 LMCache 后端。指定缩容受害副本、Program 状态安全迁移、跨租户隔离没有获得本次资格。</p>
<h2>冻结的逐项合同</h2>{sections}
<h2>历史 GPU 对照</h2><p>普通 Chat 共 {old['ordinary_chat_arrivals']} 个请求。表中为同组相对原生 Ray 的端到端 P95 变化。正数代表变慢，候选版本尚无新 GPU 样本。</p>
{chart}<table><tr><th>负载</th><th>配对一</th><th>配对二</th><th>配对三</th><th>中位数</th></tr>{''.join(rows)}</table>
<p>单入口 32 次全部到同一副本。分开访问四个节点代理时，每副本收到四次请求。历史 MB1 和 MB3 的 goodput 提升均为零，MB3 GPU 秒增加约 89.6%。历史压力、原始请求与指标见 {anchor('../acceptance/framework-v01/report.html')}。</p>
<h2>软件验收与反例</h2><p>第三方插件经历两个真实 Ray Jobs、物理卸载与状态读回，错误动作凭据返回 403，过期的停止条件返回 409。模型使用 CPU fixture。旧版卸载复现了 503。KV 流式取消复现了后台任务存活，rc3 在等待下一个 token 时连续取消两次仍允许清空。rc4 对提前关闭或异常流永久封禁该副本的破坏性清空，普通请求仍可执行。真实设备上的中止完成和缓存计数仍待验证。独立发现见 {anchor('review/FINDINGS.md')}。</p>
<h2>复部署及恢复入口</h2><p>先恢复授权路径至指定工作区并确认会话与四个 GPU UUID。操作员命令、版本、升降级及定向停止见 {anchor('deployment/README.md')}；完整检查点见 {anchor('TASKS.md')}。目标跳板 SSH 已登录，反向转发端口未监听，从跳板到目标 Dashboard 的探测也超时。本次实际生产部署无成功回执。</p>
<pre>export RIDE_PYTHON=python3.12
state="$HOME/.local/state/ride-team-production"
scripts/one-click.sh production-identify "$state"
scripts/one-click.sh production-deploy "$state"
scripts/one-click.sh production-status "$state"
scripts/one-click.sh production-remove "$state" --expected-run "$RUN"

python3 production/verify.py --offline
python3 production/verify.py</pre><p>第一条重算历史原始数据、SDK 及告警回执，核验文件完整性。第二条在生产资格缺失时返回 3。</p>
<h2>原始证据与软件版本</h2><p>{anchor('candidate-lock.json')} · {anchor('EVIDENCE.json')} · {anchor('review/README.md')} · {anchor('ACCEPTANCE.yaml')}</p><details><summary>查看证据清单及 SHA-256 前缀</summary><ul>{links}</ul></details></html>""")
