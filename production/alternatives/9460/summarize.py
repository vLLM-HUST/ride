"""Render the 9460 acceptance checkpoint from real independent reads and the frozen contract."""
import hashlib
import html
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
PRODUCTION = HERE.parents[1]


def read(path):
    return json.loads(path.read_text())


def main():
    contract=PRODUCTION/'ACCEPTANCE.yaml'
    digest=hashlib.sha256(contract.read_bytes()).hexdigest()
    if digest != (PRODUCTION/'ACCEPTANCE.sha256').read_text().split()[0]:
        raise ValueError('Unexpected acceptance contract')
    runtime=read(HERE/'runtime/cross-node/live.json')
    if runtime['ray']!='2.60.0' or runtime['dashboard']['ray_version']!='2.60.0':
        raise ValueError('Unexpected private Ray version')
    model=read(HERE/'model-05-lock.json')
    gpu_reads=read(HERE/'verified-model-pods-two-hosts.json')
    if len(gpu_reads)!=4 or any(p['exit'] or p['sha256']!=gpu_reads[0]['sha256'] for p in gpu_reads):
        raise ValueError('Four separate model reads required')
    states=[json.loads(line) for line in (HERE/'serve-timeline.jsonl').read_text().splitlines() if line]
    last=next(row for row in reversed(states) if row['run']==runtime['release']['run'])
    app=last['applications'].get('myc-ride-9460-qwen',{})
    live=HERE/'client-from-mac.json'
    inference=None
    if live.exists():
        r=read(live)
        deployments=app.get('deployments',{})
        replicas=[x for name,dep in deployments.items() if name.startswith('LLMServer:') for x in dep['replicas'] if x['state']=='RUNNING']
        response=r['response']
        if app.get('status')!='RUNNING' or not replicas or not response['choices'][0]['message']['content'].strip() or response['usage']['completion_tokens']<=0:
            raise ValueError('Model response not corroborated by Serve state')
        inference=dict(model=response['model'],text=response['choices'][0]['message']['content'],usage=response['usage'],
                       request_id=r['request_id'],model_replicas=replicas,endpoint=r['base'],observed_at=r['utc'])
    gates={k:{'status':'NOT RUN','assertions':v['assertions']} for k,v in read(contract)['checks'].items()}
    gate_evidence = {
        'P1': ['control/evidence/audited-cross-node.json', 'control/evidence/qualification-acl1-independent.json'],
        'P2': ['runtime/cross-node/live.json'],
        'P3': ['serving/smoke-summary.json', 'client-from-mac.json', 'control/evidence/qualification-acl1-readback.json'],
        'P4': ['control/evidence/qualification-acl1-readback.json'],
        'P7': ['qualification/physical-2/npu-pods.json'],
    }
    for gate, paths in gate_evidence.items():
        for path in paths:
            read(HERE/path)
        gates[gate]['partial_evidence'] = paths
    dual=read(HERE/'control/evidence/qualification-acl1-readback.json')
    independent=read(HERE/'control/evidence/qualification-acl1-independent.json')
    if (dual['job'] != independent['managed_model']['submission_id']
            or set(dual['models']) != {'qwen-0.5b', 'qwen-7b'}
            or any({r['stream'] for r in m['responses'] if r['text'] and r['usage']['completion_tokens']>0} != {True, False}
                   for m in dual['models'].values())
            or set(independent['roles']) != {'request','kv','instance'}):
        raise ValueError('Dual-model evidence or Mod identity is incomplete')
    recovery=read(HERE/'recovery/generation3/handoff-summary.json')
    restored=read(HERE/'control/evidence/recovered-9460/model-ready.json')
    sdk=read(HERE/'control/evidence/recovered-9460/p8-independent.json')
    inspector=read(HERE/'recovery/generation3/inspector-dual.json')
    if (restored['job'] not in {j.get('job_id') for j in inspector['jobs']} or inspector['alerts']
            or sdk['runtime']!=inspector['run_id'] or recovery['four_ready_nodes']!=4):
        raise ValueError('Recovered model and Runtime disagree')
    for key in ('P2','P9'):
        gates[key].update(status='BLOCKED', reason='Ray Serve and vLLM-Ascend require disjoint FastAPI versions. ray[llm] also pins vLLM 0.29.0.',
                          dependency_evidence='release/compatibility/platform/installed.json')
    gates['P8']['partial_evidence']=['control/evidence/recovered-9460/p8-independent.json']
    gates['P7']['partial_evidence']+=['recovery/inspector-during-outage.json','recovery/generation3/inspector-dual.json']
    mixed=read(HERE/'study/mixed-evidence/first-formal-audit.json')
    if mixed['arrivals']!=mixed['recorded_tasks'] or mixed['status']!='FAIL':
        raise ValueError('Check original mixed audit before adjudication')
    gates['P5'].update(status=mixed['status'],assessment_scope='request 0.1.5+ridev01.1; new builds adjudicated separately',
                       evidence='study/mixed-evidence/first-formal-audit.json')
    removed=read(HERE/'control/evidence/recovered-9460/p8-uninstalled.json')
    if (removed['entry_points'] or removed['runtime_run_id']!=sdk['runtime'] or removed['model_job']!=restored['job']
            or removed['generation']['usage']['completion_tokens']<1 or not removed['removed_installed_directories']):
        raise ValueError('Third-party package uninstall was not independently corroborated')
    gates['P8'].update(status='PASS',assessment_scope='specified third-party wheel and RIDE Runtime on generation 3',
                       evidence=['../../review/CRITERIA.md','control/evidence/recovered-9460/p8-independent.json',
                                 'control/evidence/recovered-9460/p8-uninstalled.json'])
    revised_mixed=read(HERE/'study/mixed-evidence/metrics4-final-independent.json')
    if revised_mixed['recorded_tasks'] != revised_mixed['arrivals'] or revised_mixed['status'] != 'FAIL':
        raise ValueError('Independent .4 review needs reconciliation')
    gates['P5'].update(assessment_scope='Both .1 and .4 full formal trials failed the release gate.',
                       formal_evidence=['study/mixed-evidence/first-formal-audit.json','study/mixed-evidence/metrics4-final-independent.json'])
    current_path='study/mixed-evidence/metrics6cross-final-independent.json'
    current=read(HERE/current_path)
    if (not current['complete_denominator'] or current['recorded_tasks']!=mixed['arrivals']
            or sum(current['request_outcomes'].values())<current['successful_requests']
            or len(current['effects'])!=6):
        raise ValueError('Cannot reconcile .6 full-window evidence')
    gates['P5'].update(status=current['status'],assessment_scope='Request .6, complete mixed trial on 9460')
    gates['P5']['formal_evidence'].append(current_path)
    gates['P7']['partial_evidence'].append('control/evidence/recovered-9460/metrics6cross/p7-mixed-inspector.jsonl')
    joined_path='study/mixed-evidence/metrics6cross-final-join.json'
    joined=read(HERE/joined_path)
    if (joined['runtime']!=sdk['runtime'] or joined['gates']['third_party_sdk']['status']!='PASS'
            or joined['gates']['application_removed_four_devices_idle']['status']!='PASS'):
        raise ValueError('Same-deployment teardown or SDK evidence does not reconcile')
    gates['P8']['evidence'].append(joined_path)
    gates['P8']['assessment_scope']='Third-party wheel, including physical uninstall, on the .6 mixed model Job'
    for key in ('P1','P2','P3','P4'):
        gates[key]['partial_evidence'].append(joined_path)
    clauses={}
    for source in ('audit/adjudication.json','audit/official-mods.json'):
        audit=read(HERE/source)
        if audit['runtime']!=joined['runtime']:
            raise ValueError('Clause audit belongs to another Runtime')
        for clause,item in audit['checks'].items():
            if clause in clauses and clauses[clause]['status']!=item['status']:
                raise ValueError('Independent auditors disagree on '+clause)
            clauses[clause]=dict(status=item['status'],source=source)
    for gate in ('P1','P3','P4','P5','P7'):
        subset={name:item for name,item in clauses.items() if name.startswith(gate+'.')}
        if len(subset)!=len(gates[gate]['assertions']):
            raise ValueError('Missing frozen assertion for '+gate)
        gates[gate]['clauses']=subset
        statuses={v['status'] for v in subset.values()}
        gates[gate]['status']=next(x for x in ('FAIL','BLOCKED','NOT RUN','PASS') if x in statuses)
    calibration_path='recovery/generation3/metrics6-unbracketed-release.json'
    calibration=read(HERE/calibration_path)
    if (calibration['frozen'] or calibration['formal_windows'] or calibration['stock_windows']
            or set(calibration['results'])!={'instrumented','stock-0','stock-1'}
            or any(r['sustainable'] or r['completed']!=60 or r['on_time'] for r in calibration['results'].values())):
        raise ValueError('Frozen eager calibration checkpoint changed')
    gates['P6'].update(status='BLOCKED',assessment_scope='9460 eager: original calibration found no qualifying base rate',
                       evidence=calibration_path,formal_windows=0,stock_windows=0)
    lifecycle_path='release/evidence/maintenance6/release-audit.json'
    lifecycle=read(HERE/lifecycle_path)
    if (len({r['application'] for r in lifecycle['stages'].values()})!=4
            or set(lifecycle['client'])!={'qwen-0.5b','qwen-7b'}
            or len(lifecycle['physical_devices'])!=4):
        raise ValueError('Maintenance lifecycle evidence is incomplete')
    gates['P2']['clauses']={f'P2.{n}':dict(status='PASS', source=lifecycle_path) for n in (2,3,4)}
    gates['P2']['clauses']['P2.1']=dict(status='BLOCKED',source=gates['P2']['dependency_evidence'])
    graph_path='recovery/generation3/graph6/stock-calibration-windows.json'
    graph=read(HERE/graph_path)
    if graph['primary_formal_windows'] or graph['stock_formal_windows']:
        raise ValueError('Expected stock calibration-only checkpoint')
    stock={}
    for group in ('calibration-stock-proxy-1','calibration-stock-proxy-0'):
        ladder=sorted((r for r in graph['windows'] if r['group']==group),key=lambda r:r['offered_rate'])
        if (len(ladder)<2 or ladder[-1]['sustainable'] or not all(r['sustainable'] for r in ladder[:-1])):
            raise ValueError('Stock graph calibration failed to bracket')
        stock[group]=dict(sustainable_rate=ladder[-2]['offered_rate'],overload_rate=ladder[-1]['offered_rate'],
                          overload_arrivals=ladder[-1]['arrivals'],overload_on_time=ladder[-1]['on_time'])
    gates['P6']['stock_graph_calibration']=dict(results=stock,source=graph_path)
    frozen_path='recovery/generation3/graph6/frozen.json'
    frozen=read(HERE/frozen_path)
    seal=read(HERE/'recovery/generation3/graph6/freeze-receipt.json')
    first_path='recovery/generation3/graph6/observation/first-window.json'
    first=read(HERE/first_path)
    if (hashlib.sha256((HERE/frozen_path).read_bytes()).hexdigest()!=seal['sha256'] or len(frozen['jobs'])!=seal['windows']
            or first['manifest']!=seal['sha256'] or first['job']!=frozen['jobs'][0]['key']
            or first['binding']!=frozen['binding']):
        raise ValueError('First window does not belong to the frozen graph candidate')
    gates['P6'].update(status='NOT RUN',assessment_scope='Full graph matrix pending independent final audit',
                       eager_formal_windows=gates['P6'].pop('formal_windows'),eager_stock_windows=gates['P6'].pop('stock_windows'),
                       graph_seal=seal,first_graph_window=first_path)
    retired_path='recovery/generation3/graph6/retired.json'
    retired=read(HERE/retired_path)
    if retired['seal']!=seal['sha256'] or retired['primary']['completed']!=len(retired['primary']['measured_windows']):
        raise ValueError('Retired graph campaign differs from its formal manifest')
    gates['P6'].update(status=retired['primary']['gate'], assessment_scope='Retired .6 graph campaign, request IDs missing at model boundary',
                       graph_completed=retired['primary']['completed'], stock_completed=retired['stock']['completed'], retirement=retired_path)
    trace7_path='audit/request7/native-result.json'
    trace7=read(HERE/trace7_path)
    if trace7['requests']!=144 or trace7['distinct_native_calls']!=trace7['requests']:
        raise ValueError('Independent .7 request attribution is incomplete')
    candidate7_mixed=read(HERE/"qualification7/evidence/independent-workload.json")
    graph7="recovery/generation3/graph7/"
    frozen7=read(HERE/graph7/"freeze-receipt.json")
    first7=read(HERE/graph7/"first-four-independent.json")["rows"]
    candidate7_performance=dict(workload=frozen7, first_four=[r["verified"] for r in first7],
                                source=graph7+"first-four-independent.json", final_verdict_pending=True)
    out=dict(candidate7_performance=candidate7_performance,candidate7_mixed=candidate7_mixed,candidate7_trace=trace7,maintenance_lifecycle=lifecycle_path,eager_calibration=calibration['results'],same_job_closure=joined,current_formal_mixed=current,revised_formal_mixed=revised_mixed,first_formal_mixed=mixed,restored_dual=restored,recovered_hardware=recovery,independent_sdk=sdk,archived_dual_readback=dual, target='9460',contract_sha256=digest,policy='Original gate criteria and numerical thresholds retained',
             release='INCOMPLETE',runtime=runtime['dashboard'],instance=runtime['release']['run'],verified_model=model['repository'],
             physical_hosts=sorted({p['node'] for p in gpu_reads}),latest_serve_state=last,client_inference=inference,gates=gates)
    (HERE/'summary.json').write_text(json.dumps(out,indent=2,ensure_ascii=False)+'\n')
    esc=html.escape
    rows=''.join(f'<tr><td>{k}</td><td>{v["status"]}</td><td>{esc(v["assertions"][0])}</td></tr>' for k,v in gates.items())
    reply=esc(json.dumps(inference,indent=2,ensure_ascii=False)) if inference else '等待实际生成回执'
    (HERE/'report.html').write_text(f"""<!doctype html><html lang="zh"><meta charset="utf-8"><title>9460 RIDE 实机验收</title>
<style>body{{font:16px/1.65 system-ui;max-width:980px;margin:3rem auto;padding:0 1rem;color:#162536}}table{{border-collapse:collapse}}td,th{{border-bottom:1px solid #ced7de;padding:.4rem;text-align:left}}pre{{white-space:pre-wrap;overflow-wrap:anywhere;background:#eef3f5;padding:1rem}}a{{color:#125d83}}</style>
<h1>9460 · RIDE 实机验收</h1><p><strong>INCOMPLETE</strong>　用户授权在 9460 执行原 P1–P9。冻结合同 SHA-256 <code>{digest}</code>。本页保存按代际归档的真实读回，各项正式门槛按原协议判定。</p>
<p>工作区 <code>admin/myc-ride-prod-260</code>。外层为模板 Ray 2.48，内层 Ray {esc(runtime['ray'])} 已在 4 个 NPU Pod 启动。初始四个 Pod 位于同一台物理机。定向释放首轮资源后，此次部署跨 {len(out['physical_hosts'])} 台物理机，每台两张卡。单副本已实际完成跨物理机推理。独立扩缩专项已向四个副本分流，容量增量由 P6 单独测量。vLLM 0.23.0+empty 与 vLLM Ascend 0.23.0.post1 使用 9450 的兼容代码；正式测量需固定所有对照的软件和硬件。</p>
<h2>双模型和 Controller</h2>
<p>同一 Serve 应用上，0.5B 和 7B 各自完成流式与非流式调用。三个官方 Controller 依次通过独立启停。旧代际 KV 计数读取返回 UNSUPPORTED。之后 host-4 驱逐两个 worker，旧代际停止服务。下列响应均为当时实测。<a href="control/evidence/qualification-acl1-readback.json">模型回执</a> · <a href="control/evidence/qualification-acl1-independent.json">Controller 独立读回</a> · <a href="recovery/disk-pressure.log">节点驱逐依据</a></p>
<h2>第三代工作区恢复</h2>
<p>新一代跨两台宿主机重新绑定四张 NPU。RIDE 双模型已重新通过四次独立 HTTP 生成，真实 0.5B replica 读到 prefix queries=66、hits=0。第三方 SDK Mod 的未授权写返回 403，重复操作及重启后得到同一回执；两次定向停止后 7B 仍有输出。生产检查器在故障现场识别到管理面不可达，双模型恢复后同一检查器的模型告警清零。</p><p><a href="recovery/generation3/handoff-summary.json">四卡新身份</a> · <a href="control/evidence/recovered-9460/model-ready.json">双模型与引擎计数</a> · <a href="control/evidence/recovered-9460/p8-independent.json">SDK 独立核查</a> · <a href="recovery/generation3/inspector-dual.json">恢复读回</a> · <a href="release/compatibility/README.md">生产依赖冲突</a></p>
<h2>第一版限流层正式结果</h2>
<p>3,660 秒的混合负载全部 1,997 项已记录。999 个 Chat 报错，998 个 Program 到窗口结束未完成。六个真实控制动作均无成功业务重叠，P5 判 FAIL。第三方 Mod 的两个 Job 精确停止并移除已安装的文件后，同一 7B 模型实际完成推理，P8 按该 wheel 和 Runtime 判 PASS。<a href="study/mixed-evidence/first-formal-audit.json">逐项审查及分母</a> · <a href="control/evidence/recovered-9460/p8-uninstalled.json">物理卸载期间生成</a></p>
<h2>.4 的 60 分钟实测</h2>
<img style="max-width:100%;height:auto" alt="同一时间轴上显示 60 分钟生成、六项动作和 33 个失败" src="study/mixed-evidence/metrics4-reliability.svg">
<p>全部 1,997 个任务入账。Chat 完成 993/999，Program 完成 971/998；3,990 次模型请求中有 3,982 次完整生成。60/60 分钟有成功生成，六项控制动作都与成功生成重叠。25 个 Program 在三轮生成后释放失败，6 个普通 Chat 返回 500，另有 2 个 Program 在注入故障的窗口内出现流截断。整体仍为 FAIL。<a href="study/mixed-evidence/metrics4-final-independent.json">独立判定</a> · <a href="study/mixed-evidence/metrics4-final-turns.json">逐项核销</a></p>
<h2>.6 同负载复测</h2><img style="max-width:100%" src="study/mixed-evidence/metrics4-6-paired.svg" alt="按同一 Program 和轮次核对两版限流层的完成情况"><p>Chat 完成 999/999，Program 完成 997/998。3,991 次实际发出的请求有 3,990 次完整生成。一个 Program 在第一轮收到部分 token 后失去副本，余下两轮没有发出。客户端和同一请求的 Serve 日志定位到故障注入杀死的 Actor，限流层漏记了这次截断。六项动作均与成功生成重叠，严格门槛 FAIL。</p><p><a href="study/mixed-evidence/metrics6cross-final-independent.json">独立核查</a> · <a href="study/mixed-evidence/metrics4-6-paired.json">按原 trace 对齐</a> · <a href="study/mixed-evidence/metrics6cross-victim-matched.json">请求和副本追踪</a></p>
<h2>通过 Coder 入口采集的模型响应</h2><pre>{reply}</pre><p><a href="serve-timeline.jsonl">Serve 副本时间线</a> · <a href="verified-model-pods-two-hosts.json">四 Pod 模型字节读回</a> · <a href="runtime/cross-node/live.json">Ray 身份及设备</a></p>
<p><a href="serving/smoke-summary.json">流式与非流式请求对应副本日志及 NPU 进程</a> · <a href="control/evidence/audited-cross-node.json">管理 Runtime 独立核查</a> · <a href="serving/real-ingress-ab-with-compat.log">HTTP 400 的版本对照</a></p>
<h2>发布维护窗口</h2><p>基线部署、升级、回滚、默认服务分别部署了双模型，16 次流式和非流式生成均完成。部署命令退出后，授权 Mac 客户端通过 Coder 再完成两次推理。公开停止命令核销四卡，外层 KubeRay 身份保持一致。P2.2–P2.4 通过，P2.1 的干净依赖安装仍阻塞。<a href="release/evidence/maintenance6/release-audit.json">各代身份、模型与独立回执</a> · <a href="release/compatibility/platform/README.md">两个依赖冲突</a></p>
<h2>四卡扩缩机制</h2><p>Serve 的 Ready 副本数依次为 1、2、4、1。16 条流各生成 512 个 token，四个副本分别收到 5、3、5、3 条。缩容时三个待退出副本上仍有 5 条流，全部收到终止标记；最终四张物理卡驱动进程表均为空。<a href="recovery/generation3/metrics6-p4-observation/independent.json">副本、请求与物理卡核对</a> · <a href="audit/official-mods.json">四项官方 Mod 断言</a> · <a href="audit/adjudication.json">架构、服务与观测断言</a></p>
<h2>原生单副本校准</h2><img style="max-width:100%" alt="三种原生配置的全部到达与 5 秒期限" src="recovery/generation3/metrics6-qualification/eager-calibration.png"><p>最低档每秒 0.5 个请求，512 个输入 token、128 个输出 token。三条原生路径各完成 60/60，均为 0/60 满足 5 秒。端到端 P95 分别为默认路由 7.310 秒、调优路由 7.174 秒、带指标采集的原生路由 7.053 秒。eager 模式未取得可持续基准速率，正式窗口 0/324、附加窗口 0/162。<a href="recovery/generation3/metrics6-unbracketed-release.json">三组完整分母及核销</a></p>
<h2>原生图执行校准</h2><p>同一模型 worker 的日志实读图捕获和回放。最低档下默认路由 60/60 在 5 秒内完成，端到端 P95 为 1.477 秒。默认路由每秒 2 个请求时 240/240 按时，每秒 4 个时 475/480，低于 99%。调优路由每秒 4 个时 480/480 按时，每秒 8 个时仅 40/960。两条校准曲线各运行一次，分别由完整原始到达核对，不能用来推断 Mod 收益。<a href="recovery/generation3/graph6/stock-calibration-windows.json">逐窗分母与尾延迟</a> · <a href="recovery/generation3/graph6/stock-graph-probe/graph-replay.json">引擎执行证据</a></p>
<h2>正式性能对照</h2><p>主原生校准在每秒 4 请求达到 480/480 按时，8 请求时达到 32/960。基准值固定为 4 请求/秒。首个正式窗口每秒 1.2 请求，原生单副本 144/144 按时，端到端 P95 为 1.543 秒。原合同规划 324 个主对照窗口、162 个附加 stock 窗口，共 611,712 个到达。旧版 .6 已在 7/324 个主窗后停止，附加原生窗 0/162。限流层首窗 144/144 完成，但转发时丢失请求 ID，只有 0/144 可与模型副本精确关联。P6 该候选 FAIL。<a href="recovery/generation3/graph6/frozen.json">正式计划</a> · <a href="recovery/generation3/graph6/observation/first-window.json">首次正式核验</a> · <a href="study/GRAPH_EXECUTION.md">本地逐窗核查命令</a></p>
<h2>.7 正式性能对照</h2><p>冻结基准速率每秒 4 个请求。第一组单副本、每秒 1.2 个请求，四臂均有 144/144 个按时完成，原生与限流层的首 token P95 分别为 130 和 192 毫秒。完整矩阵与三次交错重复决定最终判定。<a href="recovery/generation3/graph7/first-four-independent.json">首组逐臂数据</a> · <a href="recovery/generation3/graph7/freeze-receipt.json">本代冻结回执</a></p>
<h2>.7 正式长稳</h2><p>61 分钟内，1,997 个任务全部入账，完成 1,996 个。999 个 Chat 全部完成。998 个 Program 中有一个在强制替换 7B 副本时失去首轮流，两轮后续请求未发出。六个动作均有实机效果证据，60/60 个受检分钟有成功流量。严格长稳判定 FAIL。<a href="qualification7/evidence/independent-workload.json">完整分母及动作</a> · <a href="qualification7/evidence/independent-ingress-fault.json">原生故障归因</a></p>
<h2>.7 请求追踪资格</h2><p>修复版本在 9460 的双模型应用独立生成了 144 条流。客户端的 144 个请求标识全部在同一真实模型副本的原生成功调用中各出现一次。每条返回 128 个输出 token 和终止标记。本项核验请求归属，P1–P9 表保留此前注明的候选身份。<a href="audit/request7/native-result.json">独立核验及原件摘要</a> · <a href="qualification7/CONTRACT.md">后继候选实测协议</a></p>
<h2>原合同的完整门槛</h2><table><tr><th>门槛</th><th>完整验收</th><th>第一项断言</th></tr>{rows}</table><p><a href="summary.json">全部逐项断言和实测机器信息</a> · <a href="qualification/README.md">硬件映射及 NPU 成本口径</a> · <a href="../../ACCEPTANCE.yaml">冻结合同</a></p></html>""")


if __name__=='__main__':
    main()
