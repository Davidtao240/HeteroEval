"""Build both exports from stored measurements without contacting an endpoint."""
from datetime import datetime, timedelta, timezone
from html import escape
from statistics import median


def fmt(value, places=2):
    return "—" if value is None else f"{value:,.{places}f}"


def percent(n, d):
    return f"{100*n/d:.2f}%" if d and n is not None else "—"


def stamp(t):
    return datetime.fromtimestamp(t, timezone(timedelta(hours=8))).strftime("%Y-%m-%d %H:%M:%S") if t else "—"


def md(value):
    return escape(str(value), quote=False).replace("\n", " ").replace("\r", " ").translate(
        {ord(c): "\\"+c for c in "\\|`*[]"})


STYLE = """
*{box-sizing:border-box}
body{background:#f3f6fa;color:#172e4d;font:15px/1.65 system-ui,"Microsoft YaHei",sans-serif;margin:auto;padding:28px 4%;max-width:1280px}
header,section{background:white;padding:22px 26px;border:1px solid #dce5ef;border-radius:14px;margin:0 0 16px}
header{background:#122b4d;color:#fff}header small{color:#a4d9ff;letter-spacing:2px}
h1,h2,h3,p{margin:0 0 10px;overflow-wrap:anywhere}h1{font-size:26px}h2{font-size:19px}h3{font-size:15px}
section:first-of-type{border-left:5px solid #007a70}section:first-of-type p:first-of-type{color:#006b60;font-weight:bold;font-size:18px}
.scroll{overflow:auto;margin:10px 0 16px}table{border-collapse:collapse;width:100%;font-size:13px;white-space:nowrap}
td,th{text-align:right;padding:9px 10px;border-bottom:1px solid #e6ecf4;font-variant-numeric:tabular-nums}
th{background:#edf3fb;color:#345071}th:first-child,td:first-child{text-align:left}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,370px),1fr));gap:16px}
article{border:1px solid #dce5ef;border-radius:10px;padding:16px}
.bar{display:grid;align-items:center;grid-template-columns:48px 1fr 90px;gap:6px;font-size:13px;margin:6px 0}
.bar span{background:#eff3fa;border-radius:4px}.bar i{display:block;background:#3165c4;height:13px;border-radius:4px}
article:nth-child(n+3) i{background:#087e75}.bar b{text-align:right;font-variant-numeric:tabular-nums}
@media print{body{padding:0;font-size:11px}header{color:#172e4d}article,tr,h2{break-inside:avoid}table{font-size:10px}td,th{padding:4px}.bar i{print-color-adjust:exact}.scroll{overflow:visible}}
"""


class Report:
    def __init__(self, name, subtitle):
        self.lines = [f"# {md(name)}", "", md(subtitle), ""]
        self.html = [f'<!doctype html><html lang="zh-CN"><meta charset="utf-8">'
                     f'<meta name="viewport" content="width=device-width, initial-scale=1">'
                     f'<title>{escape(name)}</title><style>{STYLE}</style><body>'
                     f'<header><small>HETEROEVAL　/　推理性能报告</small><h1>{escape(name)}</h1>{escape(subtitle)}</header>']

    def section(self, title):
        self.lines.extend(["## "+title, ""])
        if len(self.html)>1:
            self.html.append("</section>")
        self.html.append(f"<section><h2>{title}</h2>")

    def p(self, text):
        self.lines.extend([md(text), ""])
        self.html.append(f"<p>{escape(text)}</p>")

    def table(self, headers, rows, heat=None):
        self.html.append('<div class="scroll"><table>')
        for i, row in enumerate([headers, *rows]):
            tag = "td" if i else "th"
            cells = ["—" if x is None else str(x) for x in row]
            markup=[]
            for col,x in enumerate(cells):
                ratio=heat[i-1][col] if heat and i else None
                style=f' style="background:rgba(22,125,170,{.05+.35*ratio:.3f})"' if ratio is not None else ""
                markup.append(f"<{tag}{style}>{escape(x)}</{tag}>")
            self.html.append("<tr>"+"".join(markup)+"</tr>")
            self.lines.append("| "+" | ".join(map(md,cells))+" |")
            if not i:
                self.lines.append("|"+"---|"*len(headers))
        self.lines.append("")
        self.html.append("</table></div>")

    def charts(self, groups, level=None):
        self.html.append('<div class="grid">')
        metrics = [("throughput","整机吞吐量 · tok/s",1),("tps_avg","单请求均速 · tok/s",1),
                                  ("ttft_p95","首字等待 P95 · 秒",.001),("tpot_p95","每个输出 Token 耗时 P95 · ms",1)]
        if level:
            metrics=[("ttft_p95",f"{level} 路 · 首字 P95 · 秒",.001),("peak_memory",f"{level} 路 · 单卡显存峰值 · MiB",1)]
        for key,title,scale in metrics:
            self.lines.extend(["### "+title,"","~~~text"])
            self.html.append(f"<article><h3>{title}</h3>")
            values = [g[key]*scale if g.get(key) is not None else None for g in groups]
            top = max((v or 0 for v in values),default=0) or 1
            for g, v in zip(groups,values):
                fraction = (v or 0)/top
                label = str(g["target"]) if level else f"{g['target']} 路"
                bar = "█"*(max(1,round(fraction*24)) if fraction else 0)
                self.lines.append(f"{label:>4}  {bar:<24}  {fmt(v)}")
                self.html.append(f'<div class="bar">{label}<span><i style="width:{fraction*100:.3f}%"></i></span><b>{fmt(v)}</b></div>')
            self.lines.extend(["~~~",""])
            self.html.append("</article>")
        self.html.append("</div>")


def group_results(rows, plan):
    groups = []
    for target in sorted({r["target"] for r in rows}):
        runs = [r for r in rows if r["target"]==target and not r["partial"]]
        if not runs:
            continue
        group = dict(target=target)
        for k in ("throughput","tps_avg","ttft_p95","tpot_p95"):
            values = [r.get(k) for r in runs]
            group[k] = median(values) if None not in values else None
        group["eligible"] = len(runs)==plan["rounds"] and all(
            r["peak"]>=target and r["success"]==r["sent"] and r["sent"]>0
            and r.get("throughput") is not None and r.get("ttft_p95") is not None
            and r["ttft_p95"]<=plan["ttft_limit_ms"] for r in runs)
        groups.append(group)
    return groups


def conclusions(doc, job, rows, groups):
    p=job["config"]
    done=[r for r in rows if not r["partial"]]
    def total(k):
        return sum(r[k] for r in done)
    doc.section("01　结论与建议")
    valid=[g for g in groups if g["eligible"]]
    if job["state"]!="completed":
        doc.p("任务尚未完整结束，仅展示已有测量，不给出部署建议。")
    elif valid:
        best=max(valid,key=lambda g:g["throughput"])
        doc.p(f"本轮建议优先采用 {best['target']} 路并发。整机吞吐 {fmt(best['throughput'])} tok/s，"
              f"首字等待 P95 为 {fmt(best['ttft_p95']/1000)} 秒，单请求均速 {fmt(best['tps_avg'])} tok/s。")
        if len(groups)==1:
            doc.p("仅有一个实测并发值，无法判断性能拐点。")
        elif best==groups[-1]:
            doc.p("推荐值已达本轮最高测试档，尚不能推断更高并发的表现。")
    else:
        doc.p("没有档位满足全部推荐条件。请检查请求失败、实际并发、用量覆盖和首字告警后复测。")
    if done:
        doc.p(f"完整档共 {total('sent')} 条正式请求，成功 {total('success')} 条。规则判对 {total('passed')} / {total('graded')} "
              f"（{percent(total('passed'),total('graded'))}），因长度截断 {total('cut')} 条。未判分不计入通过率。")
    doc.p(f"推荐规则：各轮均达到目标并发、正式请求全部成功、用量完整且首字 P95 不超过 {p['ttft_limit_ms']} ms，"
          "在合格档中选择吞吐量最高者。多轮取各轮指标的中位数，同值优先低并发。")
    if not groups:
        return
    doc.section("02　并发变化与等待时间")
    doc.p("横条从零开始，各图独立缩放。吞吐和均速越高越快，等待与耗时越低越好。缺测显示为 —，未完成档不参与比较。")
    doc.charts(groups)
    for a,b in zip(groups,groups[1:]):
        if not a["throughput"] or b["throughput"] is None or not a["ttft_p95"] or b["ttft_p95"] is None:
            continue
        delta=100*(b["throughput"]/a["throughput"]-1)
        ratio=b["ttft_p95"]/a["ttft_p95"]
        text=f"{a['target']} → {b['target']} 路：整机吞吐变化 {delta:+.2f}%，首字 P95 变为前一档的 {ratio:.2f} 倍。"
        if delta<=0 and ratio>1:
            text+=" 增加并发未带来吞吐收益，首字等待反而变长。"
            slots=job["preview"].get("slots")
            if slots and b["target"]>slots:
                text+=f" 该档超过登记的 {slots} 个推理槽位，可能存在排队。客户端计时无法单独确定服务端排队时长。"
        doc.p(text)


def resources(doc, gpu, totals, rows, indices):
    doc.section("05　GPU 显存、负载与能耗")
    cards=sorted(gpu.get("cards",[]),key=lambda c:c["index"])
    if not cards:
        doc.p("没有可用的 GPU 采样，无法推断显存余量、功耗和温度。")
        return
    sizes=[totals.get(c["uuid"]) for c in cards]
    capacity=sum(sizes) if all(sizes) and sorted(indices)==[c["index"] for c in cards] else None
    ratios=[c["used"]/size for c,size in zip(cards,sizes) if size and c.get("used") is not None]
    highest=percent(max(ratios),1) if len(ratios)==len(cards) else "—"
    doc.p(f"单卡最高显存占用率 {highest}。受监控 GPU 同批最高占用 {fmt(gpu.get('peak_mib'),0)} / "
          f"{fmt(capacity,0)} MiB（{percent(gpu.get('peak_mib'),capacity)}）。"
          "占用率按已用量除以采样总容量计算，余量采用驱动读数。")
    doc.p(f"含基线和恢复阶段，采样覆盖 {percent(gpu.get('coverage'),1)}，GPU 能耗估计 {fmt(gpu.get('energy_wh'))} Wh，"
          f"功耗覆盖 {percent(gpu.get('power_coverage'),1)}。采样峰值可能遗漏采样间隔内的瞬时波动。")
    for key,op,title,unit in [("free",min,"最低显存余量","MiB"),("temp",max,"最高温度","℃")]:
        values=[c[key] for c in cards if c.get(key) is not None]
        if values:
            value=op(values)
            ids="、".join(str(c["index"]) for c in cards if c.get(key)==value)
            doc.p(f"{title} {fmt(value,0)} {unit}，出现在 GPU {ids}。")
    doc.table(["GPU","峰值 MiB","总量 MiB","峰值占比","最低余量 MiB","平均负载 %","最高 ℃","平均 W","样本"],
              [(c["index"],fmt(c.get("used"),0),fmt(size,0),percent(c.get("used"),size),fmt(c.get("free"),0),
                fmt(c.get("util_avg")),fmt(c.get("temp"),0),fmt(c.get("watts_avg")),c["count"]) for c,size in zip(cards,sizes)])
    stages=[r for r in rows if r.get("gpu")]
    if stages:
        doc.table(["档","并发","同批峰值 MiB","采样覆盖","GPU 能耗 Wh","Wh / 千输出 Token"],
                  [(r["stage"],r["target"],fmt(r["gpu"]["peak_mib"],0),percent(r["gpu"]["coverage"],1),
                    fmt(r["gpu"]["energy_wh"]),fmt(r["gpu"].get("wh_per_1k"))) for r in stages])


def length_analysis(doc,job,rows):
    p=job["config"]
    levels=p["levels"]
    sizes=p["input_lengths"]
    matrix={}
    choices=[]
    frontier=None
    continuous=True
    complete=job["state"]=="completed"
    doc.section("01　按输入长度评估并发")
    doc.p(f"逐条核对服务端输入 Token（含模板），允许偏差 ±{p['input_tolerance_pct']}%。"
          "首字时间含排队与传输，无法单独测出预填充耗时。")
    for size in sizes:
        measured=[r for r in rows if r["target_input"]==size and r["input_verified"] and not r["partial"]]
        groups=group_results(measured,p)
        for g in groups:
            peaks=[max((c["used"] for c in r.get("gpu",{}).get("cards",[]) if c.get("used") is not None),default=None)
                   for r in measured if r["target"]==g["target"]]
            g["peak_memory"]=max(peaks) if None not in peaks else None
            matrix[size,g["target"]]=g
        eligible=[g for g in groups if g["eligible"]]
        best=max(eligible,key=lambda g:g["throughput"]) if eligible and complete else None
        if not best:
            continuous=False
        if continuous:
            frontier=size
        verdict=("未完成" if not complete else "无达标档") if not best else (
            f"{best['target']} 路" if len(levels)>1 else f"{levels[0]} 路达标")
        choices.append((fmt(size,0),verdict,fmt(best["throughput"]) if best else "—",
                        fmt(best["ttft_p95"]) if best else "—"))
    if frontier:
        doc.p(f"从最短输入开始，各长度至少一档达标，连续通过至 {frontier:,} Token。仅覆盖所测点，不能推断模型上下文上限。")
    elif complete:
        doc.p("首档长度没有达标组合，无法给出连续达标范围。")
    else:
        doc.p("任务未完整结束，不给出并发建议。图表仅显示已完成且长度核验通过的档位。")
    doc.p(f"各轮达到目标并发、全部请求成功、用量完整且首字 P95 ≤ {p['ttft_limit_ms']} ms 才算达标。"
          "同长度取达标档中吞吐最高者，只有一档并发时仅判断是否达标。")
    doc.table(["输入 Token","建议 / 结果","吞吐 tok/s","首字 P95 ms"],choices)
    doc.section("02　负载矩阵与长度趋势")
    doc.p("行表示目标输入长度，列表示并发。各指标独立缩放，数值越大颜色越深。多轮取中位数，显存取峰值。— 表示无有效测量。")
    for key,title in [("throughput","整机吞吐 · tok/s"),("ttft_p95","首字 P95 · ms"),("peak_memory","单卡显存峰值 · MiB"),
                      ("tps_avg","单请求速度 · tok/s"),("tpot_p95","TPOT P95 · ms")]:
        vals=[[matrix.get((size,level),{}).get(key) for level in levels] for size in sizes]
        top=max((v or 0 for row in vals for v in row),default=0) or 1
        doc.lines.extend(["### "+title,""])
        doc.html.append(f"<h3>{title}</h3>")
        doc.table(["输入 Token"]+[f"{level} 路" for level in levels],
                  [[fmt(size,0)]+[fmt(v) for v in row] for size,row in zip(sizes,vals)],
                  heat=[[None]+[v/top if v is not None else None for v in row] for row in vals])
    for level in levels:
        series=[dict(matrix.get((size,level),{}),target=size) for size in sizes]
        doc.charts(series,level)


def build_report(job, rows, events, totals, energy_lines=()):
    p=job["config"]
    preview=job["preview"]
    caps=preview["caps"]
    d,w,g,s,t=(p[k] for k in ("deployment","workload","generation","stage","telemetry"))
    doc=Report(p["name"]+" · 推理性能报告",
               f"{caps['model']} · {job['state']} · {job['id']} · 北京时间 {stamp(job.get('started'))} 至 {stamp(job.get('ended'))}")
    if p.get("input_lengths"):
        length_analysis(doc,job,rows)
    else:
        conclusions(doc,job,rows,group_results(rows,p))
    doc.section("03　测试环境与方法")
    doc.p(f"目标是在同一端点比较吞吐、首字等待与生成速度。采用闭环发压，完成请求后补发。"
          f"并发计划 {' → '.join(map(str,p['levels']))}，共 {p['rounds']} 轮。记录运行时间 {fmt(job['used_s'])} 秒。")
    source=(f"{w['dataset_id']} · {w['template_id']}" if w["kind"]=="dataset" else
            f"合成文本，目标 {w['input_tokens']} Token，共享前缀 {w['shared_prefix']}")
    if p.get("input_lengths"):
        source=f"合成文本 · {len(p['input_lengths'])} 种长度 · 共享前缀 {w['shared_prefix']}"
    end=f"{s['count']} 条" if s["end_by"]=="requests" else f"{s['seconds']} 秒"
    doc.table(["配置","记录值"],[
        ("硬件与精度",f"{caps['hardware']} · {caps['precision']}"),
        ("部署信息（用户填写）"," · ".join(f"{label} {d.get(k) if d.get(k) is not None else '—'}"
           for label,k in [("DP","dp"),("TP","tp"),("Parallel","parallel"),("MTP","mtp_max"),("每槽上下文","context_per_slot")])),
        ("分组",d.get("label") or "—"),("负载",source),("每档",f"预热 {s['warmup_count']} 条，正式 {end}，档间冷却 {s['cooldown_s']} 秒"),
        ("生成",f"{g['thinking_mode']} · Max Tokens {g['max_tokens']} · Temperature {g['temperature']} · Top P {g['top_p']} · Seed {g['seed']}"),
        ("监控",f"{t['source']} · 每 {t['interval_s']} 秒 · 显存余量预警 / 停止 {t['warn_mib']} / {t['stop_mib']} MiB" if t.get("source") else "仅客户端")])
    doc.section("04　分档性能与输出质量")
    doc.p("首字等待（TTFT）从发出请求算到首个输出片段。TPOT 衡量首段后每个输出 Token 的平均耗时。"
          "P95 表示约 95% 的有效样本不超过该值。整机吞吐为成功输出总量除以整档耗时，用量不全时不计算。")
    def label(r):
        return str(r["stage"])+("（部分）" if r["partial"] else "")
    if p.get("input_lengths"):
        doc.table(["档","目标输入","并发","实际输入范围","均值","核验"],
                  [(label(r),r["target_input"],r["target"],fmt(r["input_min"],0)+" – "+fmt(r["input_max"],0),
                    fmt(r["input_tokens_avg"]),"通过" if r["input_verified"] else "未通过或未完成") for r in rows])
    doc.table(["档","轮","目标 / 峰值","平均在途","成功 / 发送","失败","整机 tok/s","单请求 tok/s","耗时 s"],
              [(label(r),r["round"],f"{r['target']} / {r['peak']}",fmt(r.get("avg_active")),f"{r['success']} / {r['sent']}",
                r["failed"],fmt(r["throughput"]),fmt(r.get("tps_avg")),fmt(r["seconds"])) for r in rows])
    doc.table(["档","TTFT 均值 ms","TTFT P95 ms","TTFT P99 ms","TPOT 中位 ms","TPOT P95 ms","完整耗时 P95 s","成功 req/s"],
              [(label(r),fmt(r["ttft_avg"]),fmt(r["ttft_p95"]),fmt(r.get("ttft_p99")),fmt(r.get("tpot_p50")),
                fmt(r.get("tpot_p95")),fmt(r["latency_p95"]/1000 if r.get("latency_p95") is not None else None),fmt(r["rps"])) for r in rows])
    doc.table(["档","输出 Token","用量覆盖数","判对 / 已判","截断 / 有结束原因","首字告警"],
              [(label(r),fmt(r["tokens"],0) if r["usage_n"]==r["success"] else "—",r["usage_n"],f"{r['passed']} / {r['graded']}",
                f"{r['cut']} / {r['finish_n']}","—" if r["ttft_p95"] is None else ("超限" if r["ttft_p95"]>p["ttft_limit_ms"] else "正常")) for r in rows])
    resources(doc,job.get("gpu") or {},totals,rows,t.get("indices",[]))
    doc.section("06　结果适用范围")
    doc.p("结果仅适用于本次模型、请求长度与并发设置。单档少于 20 个有效样本时 P95 仅供参考，P99 至少需要 100 个样本。"
          "请求成功不代表答案正确，重复样本不代表新增独立题目。")
    if any(r["sent"]<5*r["target"] for r in rows if not r["partial"]):
        doc.p("部分档位的题量不到并发数的 5 倍，末尾请求逐渐减少会影响平均吞吐。建议增加每档请求数并重复多轮，复核候选档。")
    if energy_lines:
        doc.section(energy_lines[0])
        for line in energy_lines[1:]:
            doc.p(line)
    doc.section("附录　复核信息与事件（北京时间）")
    doc.p(f"端点 {p['endpoint_id']} · 配置指纹 {preview['hash']} · 预算已计 {job['spent']} 条（含探测尝试和预热）。"
          "下载包中的 config.json 保留完整测试参数，CSV 保留逐条记录。")
    doc.table(["时间","事件"],[(stamp(e["time"]),e["message"]) for e in events])
    return "\n".join(doc.lines), "".join(doc.html)+"</section></body></html>"
