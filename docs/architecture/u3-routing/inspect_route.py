import csv
import json
from pathlib import Path
import sys
import re

p = Path(sys.argv[1])


def read(k):
    with (p / (k + ".csv")).open(encoding="utf8") as f:
        rows = list(csv.DictReader(f))
        if any(
            not re.fullmatch(r"[A-Za-z0-9. +_-]*", v) for r in rows for v in r.values()
        ):
            raise ValueError("Invalid routing table")
        return rows


data = {}
for x in read("requests"):
    data[x["name"] + "/" + x["i"]] = [x, []]
for x in read("states"):
    data[x["name"] + "/" + x["i"]][1].append(x)
assert len(data) == 1280 and all(len(x[1]) == 8 for x in data.values())
html = """<!doctype html><html lang="zh"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>U3 路由快照</title>
<style>body{font:16px/1.6 system-ui;background:#f4f6f9;color:#152d43;margin:26px auto;max-width:1050px;padding:0 15px}section{background:white;border-radius:12px;padding:16px;margin:14px 0;overflow:auto}table{border-collapse:collapse;width:100%;white-space:nowrap}td,th{text-align:left;padding:7px 10px;border-bottom:1px solid #eef1f5}th,small{color:#506580}select,button{border:1px solid #9aabba;background:white;color:inherit;padding:6px 10px;margin:4px;font-size:15px;border-radius:6px}button{cursor:pointer}tr.hit{background:#ffe8d6}tr.free{background:#ddf5ef}h2{font-size:18px}b{font-size:19px}#bar{display:flex;height:22px}#bar i{display:block}button:hover{background:#e1eef2}h1{font-size:27px}</style>
<small>单机 8 × 910B2　/　1,280 次路由决策　/　所有时间单位为毫秒</small>
<h1>选择副本时，引擎在做什么？</h1>
<div id="filter"></div>
<section><div id="title"></div><div id="bar"></div><div id="time"></div></section>
<section><h2>分配前的八个副本</h2><div id="snap"></div><small>浅橙为选中，浅绿为零深度。已绑定序列包含执行中及完成未回执的任务。前向返回只表示主机阶段，不能推断设备已经空闲。</small></section>
<section><h2>相同输入在其他策略下的独立实测</h2><div id="other"></div><small>各策略先前的队列不同，耗时之差不能解释为单次改派的收益。回执仅含结果摘要，无图片网络传输。</small></section>
<script>
const data=PAYLOAD,el=k=>document.getElementById(k),fmt=x=>Number(x).toFixed(2)
const names={p2c4:'两随机候选 4',rr4:'轮询 4',jsq4:'最短队列 4',jsq2:'最短队列 2',jsq1:'最短队列 1'}
function sel(id,obj){return '<select id="'+id+'" onchange="draw()">'+Object.entries(obj).map(([k,v])=>'<option value="'+k+'">'+v+'</option>').join('')+'</select>'}
el('filter').innerHTML=sel('round',{0:'第一轮',1:'第二轮'})+sel('load',{burst:'突发',steady:'持续'})+sel('mode',names)+sel('request',Array.from({length:64},(_,i)=>'请求 '+i))+'<button onclick="worst()">本波最慢</button>'
el('round').value='1';el('request').value='63'
function wave(m){return el('round').value+'-'+el('load').value+'-'+m+'/'}
function worst(){const a=wave(el('mode').value);el('request').value=Object.keys(data).filter(k=>k.startsWith(a)).sort((a,b)=>data[b][0].e2e-data[a][0].e2e)[0].split('/')[1];draw()}
const table=(h,b)=>'<table><tr>'+h.split(' ').map(k=>'<th>'+k+'</th>').join('')+'</tr>'+b+'</table>'
const row=(a,c='')=>'<tr class="'+c+'">'+a.map(v=>'<td>'+v+'</td>').join('')+'</tr>'
function phase(p){return p==0?'无执行标记':p==1?'准备输入':p==2?'输入已准备':p<=10?'第 '+(p-2)+' 次前向返回':p==11?'去噪已同步':p==12?'图像解码已同步':'PNG 已完成'}
function draw(){
 const m=el('mode').value,i=el('request').value,[r,S]=data[wave(m)+i]
 el('title').innerHTML='<b>选中副本 '+r.rank+'　共 '+fmt(r.e2e)+' ms</b>　'+(Number(r.idle_bypass)?'有零深度副本未选中':'')
 const seg=[['入口','entry','#4064a2'],['绑定后等待','bound','#ba541d'],['执行','service','#13776b'],['回执','receipt','#634d94']]
 el('bar').innerHTML=seg.map(([l,k,c])=>'<i style="width:'+100*r[k]/r.e2e+'%;background:'+c+'"></i>').join('')
 el('time').innerHTML=seg.map(([l,k,c])=>'<span style="color:'+c+'">'+l+' '+fmt(r[k])+'</span>').join('　')
 el('snap').innerHTML=table('副本 候选 深度 已绑定序列 执行请求 主机状态 已执行',S.map(s=>row([s.rank,+s.candidate?'是':'否',s.depth,s.pending||'—',s.running==-1?'—':s.running,phase(+s.phase),s.age_ms?fmt(s.age_ms):'—'],+s.chosen?'hit':s.depth==0?'free':'')).join(''))
 el('other').innerHTML=table('策略 副本 入口 绑定后等待 执行 总时间',Object.keys(names).map(k=>{let x=data[wave(k)+i][0];return row([names[k],x.rank,...['entry','bound','service','e2e'].map(f=>fmt(x[f]))],m==k?'hit':'')}).join(''))
}
draw()
</script></html>"""
Path("inspect.html").write_text(
    html.replace("PAYLOAD", json.dumps(data, separators=(",", ":")))
)
