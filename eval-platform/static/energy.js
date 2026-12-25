(() => {
 const $=s=>document.getElementById(s), esc=escapeHtml, enc=encodeURIComponent
 const stamp=t=>new Date(t).toLocaleString('zh-CN',{timeZone:'Asia/Shanghai',hour12:false})
 const num=(v,n=2)=>v==null?'—':v>0&&v<10**-n?v.toExponential(2):v.toFixed(n)
 const label={published:'已采集',recording:'记录中',queued:'等待采集',unbound:'未绑定',unavailable:'无法计量',collecting:'采集中',interrupted:'中断',estimated:'估算',valid:'有效',partial:'部分覆盖',unknown:'未知',exclusive:'独占',deployment_complete:'全量服务',deployment:'候选设备',shared:'存在共享',clock_uncertain:'时钟异常',
 unverified_attribution:'缺少归属证据',measurement:'精度不足',incomplete:'未完成',usage_missing:'缺少真实用量',ratio_unavailable:'无正式比率',slo_unverified:'目标未核实',quality_missing:'缺少质量证据',small_sample:'不足 100 个成功样本',insufficient_rounds:'轮次不足或重复',shared_load:'同卡窗口重叠',input_unverified:'输入未核实',target_not_reached:'并发未达标',not_published:'等待发布',revision_conflict:'报告已更新，请刷新',invalid_evidence:'证据未登记或范围不符',version_conflict:'版本冲突，请刷新',unstable_baseline:'基线波动超过 5%',disabled:'能耗采集未开启',trend_unavailable:'采集源不可用',invalid_device:'所选设备不在当前清单',monitor_unavailable:'Prometheus 不可用',invalid_window:'时间范围无效'}
 const status=k=>esc(Object.hasOwn(label,k)?label[k]:k)
 const reasons=xs=>xs?.map(status).join('、')||'—'
 const cards=xs=>'<div class="en-kpis">'+xs.map(([k,v])=>`<div><span>${k}</span><strong>${v}</strong></div>`).join('')+'</div>'
 const table=(head,rows)=>`<div class="en-table" tabindex="0"><table><thead><tr>${head.map(k=>'<th>'+k+'</th>').join('')}</tr></thead><tbody>${rows.map(r=>'<tr>'+r.map(x=>'<td>'+x+'</td>').join('')+'</tr>').join('')}</tbody></table></div>`
 const actions=(root,fn)=>async ev=>{
  const err=root.querySelector('[data-error]')
  if(err)err.textContent=''
  try{await fn(ev)}catch(e){if(e.name!=='AbortError'&&err)err.textContent=e.message}
 }
 async function get(path,body,signal,key){
  const timeout=AbortSignal.timeout(path==='capabilities?refresh=true'?30000:15000)
  signal=signal?AbortSignal.any([signal,timeout]):timeout
  let res,data
  try{
   res=await fetch('/api/energy/'+path,{signal,method:body?'POST':'GET',body:body?JSON.stringify(body):undefined,
    headers:{'Content-Type':'application/json',...(key?{'Idempotency-Key':key}:{})}})
   data=await res.json()
  }catch(error){
   if(timeout.aborted)throw Error('请求超时，请重试')
   if(signal.aborted)throw signal.reason
   throw Error('服务连接失败，请重试')
  }
  if(!res.ok){
   const code=data.detail?.code||data.detail
   if(res.status===403)throw Error('请从本机原页面访问')
   if(res.status===422&&path.startsWith('overview/'))throw Error('参数无效，请刷新节点清单或切换时段')
   if(res.status===429)throw Error('查询队列已满，请稍后手动重试')
   if(res.status===503&&['monitor_unavailable','trend_unavailable'].includes(code))throw Error('请检查监控服务和 SSH 转发')
   if(res.status===404&&path.startsWith('overview/'))throw Error('总览接口尚未提供')
   throw Error(label[code]||(typeof code==='string'?code:'请检查输入范围和版本'))
  }
  if(res.status===202&&path.startsWith('overview/history?'))return {...data,pending:true}
  return data
 }
 let cap={},cart=[]
 const controls=[['ttft_ms','单请求首字上限 ms'],['tpot_ms','单 Token 上限 ms'],['e2e_ms','整次请求上限 ms'],['p95_ttft_ms','首字 P95 上限 ms'],['p95_tpot_ms','单 Token P95 上限 ms'],['success_rate_min','成功率下限 0–1'],['accuracy_min','准确率下限 0–1'],['throughput_min','最低输出 Token/s'],['scope_ref','归属证据编号'],['quality_report_ref','质量报告编号'],['baseline_ref','基线名称'],['tariff_ref','电价名称']]
 function fields(p){
  if(!cap.enabled&&!p)return ''
  return `<details><summary>GPU 能效 · 服务目标与证据（可选）</summary><p>按本轮真实请求判断。留空只做观测，不能推荐上线。</p>
  <div class="en-grid">${controls.map(([k,l],i)=>`<label>${l}<input class="field" name="en_${k}" ${i<8?'type="number" step="any" min="0"':''} value="${esc((i<8?p?.slo?.[i<3?'request':'stage']?.[k]:p?.[k])??'')}"></label>`).join('')}</div>
  <label><input type="checkbox" name="en_pass" ${p?.slo?.request?.require_pass?'checked':''}> 仅判分通过才算达标</label>
  <label><input type="checkbox" name="en_skip" ${p?.enabled===false?'checked':''}> 跳过本任务采集</label></details>`
 }
 function policy(v){
  if(v.en_skip)return {enabled:false}
  const request={},stage={},p={}
  controls.forEach(([k],i)=>{
   const x=v['en_'+k]
   if(x!==' '&&x!=null&&x!=='')(i<3?request:i<8?stage:p)[k]=i<8?Number(x):x.trim()
  })
  if(v.en_pass)request.require_pass=true
  if(Object.keys(request).length+Object.keys(stage).length)p.slo={request,stage}
  return Object.keys(p).length?p:null
 }
 function plot(points,unit,axis,start){
  const valid=points.filter(p=>p[1]!=null)
  if(!valid.length)return '<p>暂无有效采样</p>'
  const values=valid.map(p=>p[1]),max=Math.max(...values)||1
  const a=start??points[0][0],b=points.at(-1)[0]
  let pen='M',path='',dots=''
  for(const [t,v] of points){
   if(v==null){pen='M';continue}
   const x=6+788*(t-a)/(b-a||1),y=103-90*v/max
   path+=pen+x+','+y
   dots+='<circle fill="currentColor" cx="'+x+'" cy="'+y+'" r="2"><title>'+stamp(t)+' · '+num(v,5)+' '+unit+'</title></circle>'
   pen='L'
  }
  return `<figure><figcaption>${axis} · ${unit}　最高 ${num(max===1&&!Math.max(...values)?0:max,4)}</figcaption>
  <svg role="img" aria-label="${axis}" viewBox="0 0 800 110" preserveAspectRatio="none"><path fill="none" stroke="currentColor" vector-effect="non-scaling-stroke" stroke-width="2" d="${path}"/>${dots}</svg>
  <div class="en-row"><small>${stamp(a)}</small><small>${stamp(b)}</small></div></figure>`
 }
 function lines(data){
  return '<p>北京时间 · 缺口断开，恢复后分段累计</p>'+plot(data.power_w,'W','采样功率')+plot(data.cumulative_wh,'Wh','累计电量')+
   '<details><summary>采样明细</summary>'+table(['时间','指标','值'],['power_w','cumulative_wh'].flatMap(k=>data[k].map(([t,v])=>[stamp(t),k,num(v,4)])))+'</details>'
 }
 function details(u,i,kind){
  const m=u.measurement,r=u.requests,s=r.slo||{},v=u.unit_ratio||u.reference_ratio
  const dev=u.snapshot.devices||[]
  const rows=dev.map(d=>{
    const c=m.cards?.find(c=>c.uuid===d.uuid)
    return [esc(d.node)+' · GPU '+d.gpu_index,esc(d.uuid.slice(-8)),esc(d.model),c?.covered_ms==null?'—':num(c.covered_ms/1000)+' s',
    c?.common_j==null?'—':num(c.common_j/3600,4),m.energy_j>0&&c?.common_j!=null?`<meter min="0" max="1" value="${c.common_j/m.energy_j}"></meter> ${num(c.common_j/m.energy_j*100,1)}%`:'—']
  })
  return `<details class="en-unit" data-index="${i}"><summary>${esc(u.description)}</summary>
  <p>${esc(u.snapshot.model||'未知模型')} · ${esc([...new Set(dev.map(d=>d.node))].join('、'))} · ${dev.length} 卡 · 输出 ${r.output_tokens??'—'} Token · ${status(m.quality||u.state)} · ${status(u.sharing)} · ${u.evidence?.valid?'证据有效':'归属未核实'} · ${u.replay_available?'可复算':'无可用复算证据'}</p>
  <p>${stamp(u.window.a_ms)} 至 ${u.window.b_ms?stamp(u.window.b_ms):'未封段'} · 北京时间 · 版本 ${u.active_revision} · ${status(u.scope)}</p>
  ${cards([['观测电量 Wh',num(m.observed_energy_j==null?null:m.observed_energy_j/3600,4)],['tokens/J',num(v?.tokens_per_j,4)],['共同覆盖',m.coverage_all==null?'—':num(m.coverage_all*100)+'%'],['平均功率 W',num(m.power_avg_w)],['峰值 W',num(m.power_peak_w)],['达标请求/s',num(s.goodput,4)],['J / 输出 Token',num(v?.j_per_token,4)],['kWh / 百万 Token',num(v?.kwh_per_million,4)]])}
  <p>${u.reference_ratio?'仅供参考 · ':''}首字 P95 ${num(s.ttft?.p95)} ms · 单 Token P95 ${num(s.tpot?.p95)} ms · 达标 ${s.good??'—'} / ${r.sent??'—'} · 截断 ${r.truncated??'—'} · 预热请求 ${r.warmup??'—'} · 排空 ${num(r.drain_s)} s</p>
  ${u.incremental_j!=null?'<p>扣除空闲基线后 '+num(u.incremental_j/3600,4)+' Wh</p>':''}
  <p>${u.baseline_error?'基线不适用 · ':''}${u.error?status(u.error)+' · ':''}${u.blocked_by.length?'限制条件 · '+reasons(u.blocked_by):'单轮合格'}</p>
  ${table(['设备','UUID 尾号','型号','覆盖时长','共同区间 Wh','占比'],rows)}
  <div class="en-row">
   ${u.replay_available?'<select aria-label="曲线设备" data-device><option value="">全部设备</option>'+dev.map(d=>'<option value="'+esc(d.uuid)+'">'+esc(d.node)+' · GPU '+d.gpu_index+'</option>').join('')+'</select><button class="btn" data-op="plot">功率与电量</button>':''}
   <button class="btn" data-op="proof">核验证据</button>
   ${cap[kind]&&u.state==='published'?'<button class="btn" data-op="attach">关联证据</button>':''}
   ${cap[kind]&&['published','unavailable'].includes(u.state)?'<button class="btn" data-op="retry">重新采集</button>':''}
   ${cap.advanced?'<button class="btn" data-op="add">加入对比</button><button class="btn" data-op="cost">电费试算</button>':''}
  </div><div data-detail></div></details>`
 }
 function clear(box){if(!box)return;box.hidden=true;box.replaceChildren();box._ctrl?.abort();clearTimeout(box._timer)}
 function scatter(group,key,name){
  const pairs=group.candidates.filter(g=>g.median!=null&&g[key]!=null)
  if(!pairs.length)return ''
  const xmax=Math.max(...pairs.map(g=>g[key]))||1,ymax=Math.max(...pairs.map(g=>g.maximum))||1
  const y=v=>115-100*v/ymax
  return '<figure><figcaption>'+name+' × J/token · 竖线为各轮范围，橙色为不合格档</figcaption><svg viewBox="0 0 600 145" role="img" aria-label="'+name+'与单位能耗">'+pairs.map(g=>{
   const x=20+550*g[key]/xmax,c=g.reasons.length?'#b85111':'#1965d6'
   return '<g fill="'+c+'"><path stroke="'+c+'" stroke-width="3" d="M'+x+' '+y(g.minimum)+'V'+y(g.maximum)+'"/><circle cx="'+x+'" cy="'+y(g.median)+'" r="5"><title>'+num(g.median,4)+' J/token</title></circle><text x="'+x+'" y="135" text-anchor="middle">'+num(g[key],1)+'</text></g>'
  }).join('')+'</svg></figure>'
 }
 async function render(box,kind,id,frozen=null){
  clear(box)
  if(!id)return
  if(box.id==='enDetail'){box.hidden=false;box.textContent='读取执行窗口…'}
  const path='jobs/'+kind+'/'+enc(id),signal=(box._ctrl=new AbortController()).signal
  try{
   const data=frozen||await get(path,null,signal)
   if(signal.aborted)return
   if(!data.units.length){
    box.hidden=box.id!=='enDetail'
    box.textContent='该任务暂无执行窗口'
    return
   }
   const rev=data.energy_revision,units=data.units
   const url='/api/energy/'+path+'/export?energy_revision='+enc(rev)
   const decision=data.decisions.map(d=>`<div><h3>能效建议 · ${d.target_input?d.target_input+' 输入 Token':'同一负载'}</h3>
      <p>${d.uncertain?'差异不足，建议复测':d.recommended?'建议并发 '+d.recommended:'暂无合格档位'}　最高吞吐并发 ${d.max_throughput??'—'}　最低单位能耗并发 ${d.lowest_energy??'—'}</p>
      ${table(['并发','吞吐 Token/s','中位 J/token','最小 – 最大','合计 J/token','限制'],d.candidates.map(g=>[g.value??'—',num(g.throughput),num(g.median,4),num(g.minimum,4)+' – '+num(g.maximum,4),num(g.weighted,4),reasons(g.reasons)]))}${scatter(d,"value","并发")}${scatter(d,"throughput","吞吐 Token/s")}</div>`).join('')
   box.hidden=false
   box.innerHTML=`<article class="en-panel"><div class="en-row"><h2>GPU 窗口能耗</h2><div><a class="btn" href="${url}">脱敏报告</a> ${units.every(u=>u.replay_available)?'<a class="btn" href="'+url+'&evidence=true">复算包</a>':''}</div></div>
     <p>仅统计板卡。未核实流量归属时，只展示设备窗口观测。离线或缺测不按零计算。</p>
     ${data.summary.energy_wh!=null?cards([['完整窗口 Wh',num(data.summary.energy_wh,4)],['时长 s',num(data.summary.seconds)],['J / 输出 Token',num(data.summary.j_per_token,4)]]):''}
     ${units.length>1?'<label>执行窗口 / 档位 <select data-window><option value="">全部窗口</option>'+units.map((u,i)=>'<option value="'+i+'">'+esc(u.description)+'</option>').join('')+'</select></label>':''}
     ${decision}${units.map((u,i)=>details(u,i,kind)).join('')}<p role="status" data-error></p></article>`
   const picker=box.querySelector('[data-window]')
   if(picker)picker.onchange=()=>{
    for(const row of box.querySelectorAll('.en-unit')){
     row.hidden=picker.value!==''&&row.dataset.index!==picker.value
     row.open=row.dataset.index===picker.value
    }
   }
   box.onclick=actions(box,async ev=>{
     const op=ev.target.dataset.op
     if(!op)return
     const row=ev.target.closest('[data-index]'),u=units[+row.dataset.index],out=row.querySelector('[data-detail]')
     const unitPath=path+'/units/'+enc(u.unit_id),ref={kind,job_id:id,unit_id:u.unit_id,energy_revision:rev}
     row._request?.abort()
     row._request=new AbortController()
     const current=AbortSignal.any([signal,row._request.signal])
     if(op==='plot'||op==='proof'||op==='cost')out.replaceChildren()
     if(op==='plot'){
       out.textContent='读取采样…'
       const params=new URLSearchParams({metric:'power_w',energy_revision:rev,unit_id:u.unit_id})
       const device=row.querySelector('[data-device]').value
       if(device)params.set('uuid',device)
       try{
        const result=await get(path+'/series?'+params,null,current)
        out.innerHTML=lines(result.curves)
       }catch(error){if(!current.aborted)out.textContent=error.message}
     }
     if(op==='proof'){
       const e=await get(unitPath+'/evidence',null,current)
       out.innerHTML='<p>'+esc(e.valid?'证据有效':'尚未核实')+' · 部署摘要 '+esc(e.deployment)+'</p>'+table(['时间','事件','原因'],e.events.map(x=>[stamp(x.at*1000),esc(x.event),esc(x.code||'—')]))
     }
     if(op==='add'){
       const existing=cart.findIndex(x=>x.kind===kind&&x.job_id===id&&x.unit_id===u.unit_id)
       if(existing>=0)cart[existing]=ref
       else if(cart.length<4)cart.push(ref)
       else {out.textContent='已选满 4 个窗口，请先移除一项';return}
       out.textContent='已选 '+cart.length+' / 4 · 在能效分析中心对比'

     }
     if(op==='cost'){
       const items=await get('tariffs',null,current)
       if(!items.length){out.textContent='暂无可用电价，请在采集管理与配置中添加';return}
       out.innerHTML='<label>费率版本 <select data-rate><option value="">请选择</option>'+items.map((x,i)=>'<option value="'+i+'">'+esc(x.name)+' v'+x.version+' · '+x.price+' '+esc(x.currency)+'/kWh</option>').join('')+'</select></label><p></p>'
       out.querySelector('select').onchange=actions(box,async e=>{
         const item=items[e.target.value]
         out.querySelector('p').textContent=''
         if(!item)return
         const {cost}=await get('cost/preview',{...ref,tariff_ref:item.name,version:item.version},current)
         if(items[e.target.value]!==item)return
         out.querySelector('p').textContent=cost?'GPU 电费 '+num(+cost.amount,6)+' '+cost.currency+' · 每百万 Token '+(cost.per_million==null?'—':num(+cost.per_million,4)):'电量不完整或费率未覆盖全窗'
       })
     }
     if(op==='retry'||op==='attach'){
       const v=prompt(op==='retry'?'补采原因（只读取历史指标）':'输入已审批的本地证据编号')
       if(!v?.trim())return
       ev.target.disabled=true
       try{
        if(op==='retry'){
         if(row._reason!==v){row._key=crypto.randomUUID();row._reason=v}
         await get(path+'/retry',{unit_id:u.unit_id,energy_revision:rev,reason:v},signal,row._key)
        }else await get(unitPath+'/evidence',{energy_revision:rev,scope_ref:v},signal)
        if(!signal.aborted)render(box,kind,id)
       }finally{ev.target.disabled=false}
     }
   })
   if(data.enabled&&units.some(u=>['queued','collecting','recording'].includes(u.state))){
    box._timer=setTimeout(()=>{
     if(!box.isConnected||!box.offsetWidth||document.hidden)return
     if(kind==='eval'&&box.id==='energyReport')loadReport().catch(()=>{})
     else render(box,kind,id)
    },15000)
   }
  }catch(e){if(!signal.aborted){box.hidden=false;box.textContent=e.message}}
 }
 async function poll(params,signal){
  const uri='trend?'+new URLSearchParams(params)
  while(!signal?.aborted){
   const data=await get(uri,null,signal)
   if(!data.query_id)return data
   await new Promise(ok=>setTimeout(ok,2000))
  }
 }
 async function history(plotEl,note,node,uuid,start,end,signal){
  plotEl.classList.add('en');plotEl.style.height='auto';plotEl.replaceChildren()
  const params={from_ms:Math.floor(start*1000),to_ms:Math.floor(end*1000)}
  if(node)params.node=node
  if(uuid)params.uuid=uuid
  if(end-start>86400)throw Error('设备曲线最多查询 24 小时')
  const data=await poll(params,signal)
  if(signal.aborted)return
  const m=data.measurement
  note.textContent=`${status(m.quality)} · ${num(m.observed_energy_j==null?null:m.observed_energy_j/3600,4)} Wh · 共同覆盖 ${num(m.coverage_all*100)}% · ${data.source} ${data.provisional?'（尾部待定）':''}`
  plotEl.innerHTML=lines(data.curves)
 }

 const ranges={'1h':1,'24h':24,'7d':168,'30d':720}
 const tabs={overview:'集群能耗总览',jobs:'推理任务能效',compare:'能效对比',manage:'采集管理与配置'}
 let tab='overview',node='',range='24h',job='',axis='concurrency',page
 const lastSuccess=new Map()
 Object.assign(label,{
  no_samples:'无样本',stale_sample:'样本过期',missing_gpu:'缺卡',inventory_unknown:'范围未知',
  uuid_conflict:'设备归属冲突',invalid_sample:'异常样本',counter_reset:'计数器重置',
  power_fallback:'按功率积分',sampling_gap:'采样断档',short_window:'窗口过短',
  insufficient_coverage:'覆盖不足',missing_tariff:'未配置电价',ambiguous_tariff:'费率冲突',
  tariff_gap:'费率未覆盖全月',advanced_disabled:'高级功能未开启',evidence_expired:'证据已过期'
 })
 const percent=x=>x==null?'—':num(x*100,1)+'%'
 const coverageText=x=>x>=.9995&&x<1?'不足 100%':percent(x)
 const quality=d=>[status(d.quality),d.provisional?'暂定，末尾可能补齐':'',...d.reasons.map(status)].filter(Boolean).join(' · ')
 const retry='<button class="btn" data-refresh>重试</button>'
 function failure(error){
  return `<div role="alert">${esc(error.message)} ${retry}</div>`
 }
 function stop(){
  page?.abort()
  clear($('enDetail'))
 }
 async function center(next='overview'){
  const firstLoad=!page&&location.hash==='#energy'
  stop()
  tab=next
  page=new AbortController()
  const {signal}=page
  const root=$('view-energy')
  root.innerHTML=`<div class="page-head"><div><h1>能效分析中心</h1><p>GPU 板卡 · 北京时间</p></div><button class="btn" data-refresh>刷新</button></div>
   <div class="en-tabs">${Object.entries(tabs).map(([id,name])=>`<button data-tab="${id}" aria-pressed="${id===tab}">${name}</button>`).join('')}</div>
   <div id="enBody">正在加载…</div><p data-error role="status"></p>`
  root.onclick=e=>{
   const button=e.target.closest('button')
   if(!button)return
   if(button.dataset.tab)center(button.dataset.tab)
   if(button.hasAttribute('data-refresh'))center(tab)
   if(button.dataset.node){node=button.dataset.node;center()}
  }
  try{
   const config=await (firstLoad?initialConfig:get('capabilities',null,signal))
   if(signal.aborted)return
   cap=config
   if(!cap.advanced&&ranges[range]>24)range='24h'
   await {overview,jobs:taskList,compare:comparison,manage}[tab](signal)
  }catch(error){
   if(!signal.aborted)$('enBody').innerHTML=failure(error)
  }
 }
 function startTime(key,end){
  if(ranges[key])return end-ranges[key]*3600000
  const date=new Date(end+28800000)
  return Date.UTC(date.getUTCFullYear(),date.getUTCMonth(),key==='month'?1:date.getUTCDate())-28800000
 }
 function groups(data,byNode){
  const complete=['valid','estimated'].includes(data.quality)
  const title=byNode?'节点能耗':'GPU 型号能耗'
  const items=byNode?data.by_node:data.by_model
  return `<section class="en-panel"><h2>${title}${complete&&data.energy_kwh>0?(byNode?'排行':'占比'):'观测明细'}</h2>`+
   items.map(item=>`<div class="en-group">
    ${byNode?`<button data-node="${esc(item.key)}">${esc(item.key)}</button>`:esc(item.key)}
    <small>${item.cards} 卡</small><b>${num(item.energy_kwh,3)} kWh</b>
    ${complete&&item.share!=null?`<span>${percent(item.share)}</span><progress max="1" value="${item.share}"></progress>`:''}
   </div>`).join('')+'</section>'
 }
 function trends(data){
  const points=data.points
  const head=`<div class="en-row"><b>均功率 ${num(data.avg_power_w)} W　观测电量 ${num(data.energy_kwh,3)} kWh</b>
   <span>覆盖 ${coverageText(data.coverage)} · 有效 ${num(data.covered_ms/60000,1)} 分钟 · ${quality(data)}</span></div>`
  if(data.energy_kwh==null)return head+'暂无共同有效样本'
  return head+plot(points.map(p=>[p.to_ms,p.avg_power_w]),'W','平均功率',data.from_ms)+
   plot(points.map(p=>[p.to_ms,p.cumulative_kwh]),'kWh','累计用电',data.from_ms)+
   `<details><summary>分时明细 · ${points.length} 个区间</summary>`+
   table(['北京时间','功率 W','电量 kWh','累计 kWh','覆盖率'],points.map(p=>[
    stamp(p.from_ms)+' – '+stamp(p.to_ms),num(p.avg_power_w,4),num(p.energy_kwh,5),num(p.cumulative_kwh,5),coverageText(p.coverage)]))+
   `</details><small>${esc(data.source)} · ${data.expected_cards??'未知'} 卡 · 生成于 ${stamp(data.created_ms)}</small>`
 }
 async function queryHistory(url,signal,box){
  const deadline=AbortSignal.timeout(120000)
  const combined=AbortSignal.any([signal,deadline])
  try{
   while(true){
    const data=await get(url,null,combined)
    if(!data.pending)return data
    box.textContent='正在统计，等待查询完成…'
    await new Promise((resolve,reject)=>{
     const cancel=()=>{clearTimeout(timer);reject(combined.reason)}
     const timer=setTimeout(()=>{
      combined.removeEventListener('abort',cancel)
      resolve()
     },data.retry_after_s*1000)
     combined.addEventListener('abort',cancel,{once:true})
    })
   }
  }catch(error){
   if(deadline.aborted)throw Error('统计耗时较长，稍后重试')
   throw error
  }
 }
 function overview(signal){
  const body=$('enBody')
  if(!cap.enabled){
   body.innerHTML='<p>能耗采集未开启，可查看历史任务。</p><button class="btn" data-tab="jobs">推理任务能效</button>'
   return
  }
  body.innerHTML=`<div class="en-row"><label>节点 <select id="enNode"><option value="">全部节点</option></select></label>
   <small id="enSource"></small></div>
   <div class="en-stats">${['当前 GPU 总功率','今日 GPU 耗电量','本月 GPU 耗电量','本月 GPU 电费试算'].map((name,i)=>
    `<article><span>${name}</span><div id="enStat${i}">${i>=2&&!cap.advanced?'高级功能未开启':'读取中…'}</div></article>`).join('')}</div>
   <section class="en-panel"><div class="en-row"><h2>用电趋势</h2><div class="en-period">${Object.keys(ranges).map((k,i)=>
    `<button data-range="${k}" ${!cap.advanced&&ranges[k]>24?'disabled':''} aria-pressed="${k===range}">${['1 小时','24 小时','7 天','30 天'][i]}</button>`).join('')}</div></div>
    <div id="enTrend">读取中…</div></section><div id="enGroups"></div>`
  const select=$('enNode')
  if(node)select.add(new Option(node,node,true,true))
  select.onchange=()=>{node=select.value;center()}
  let end,selection
  function showError(box,key,error){
   const last=lastSuccess.get(node+'|'+key)
   box.innerHTML=failure(error)+(last?`<small>上次成功 ${stamp(last)}</small>`:'')
  }
  async function load(key,requestSignal){
   const rolling=!!ranges[key]
   const box=rolling?$('enTrend'):$(key==='today'?'enStat1':'enStat2')
   const cost=key==='month'&&$('enStat3')
   const start=startTime(key,end)
   if(start===end){
    box.textContent='等待首个样本'
    if(cost)cost.textContent=box.textContent
    return
   }
   const params=new URLSearchParams({range:key,from_ms:start,to_ms:end})
   if(node)params.set('node',node)
   try{
    const data=await queryHistory('overview/history?'+params,requestSignal,box)
    if(requestSignal.aborted)return
    lastSuccess.set(node+'|'+key,data.created_ms)
    if(rolling){
     box.innerHTML=trends(data)
     $('enGroups').innerHTML=data.by_node.length?groups(data,true)+groups(data,false):''
     return
    }
    box.innerHTML=`<strong>${num(data.energy_kwh,3)} <small>kWh</small></strong><small>${quality(data)} · 覆盖 ${coverageText(data.coverage)}<br>${esc(data.source)} · 截至 ${stamp(data.to_ms)}</small>`
    if(cost){
     const c=data.cost
     cost.innerHTML=c?`<strong>${esc(c.amount)} <small>${esc(c.currency)}</small></strong><small>${quality(data)} · ${esc(c.tariff_ref)} v${c.version}<br>${esc(c.price)} ${esc(c.currency)}/kWh</small>`:
      `<strong>—</strong><small>${status(data.cost_reason)}</small>`
    }
   }catch(error){
    if(requestSignal.aborted)return
    showError(box,key,error)
    if(cost)cost.innerHTML=box.innerHTML
   }
  }
  function trend(){
   selection?.abort()
   selection=new AbortController()
   $('enGroups').replaceChildren()
   $('enTrend').textContent='读取中…'
   load(range,AbortSignal.any([signal,selection.signal]))
  }
  body.querySelector('.en-period').onclick=e=>{
   const value=e.target.dataset.range
   if(!value||range===value)return
   range=value
   for(const b of body.querySelectorAll('[data-range]'))b.setAttribute('aria-pressed',b.dataset.range===range)
   if(end)trend()
  }
  let timer
  signal.addEventListener('abort',()=>clearTimeout(timer))
  async function live(){
   const box=$('enStat0')
   let time
   try{
    const d=await get('overview/live'+(node?'?node='+enc(node):''),null,signal)
    if(signal.aborted)return
    time=d.as_of_ms
    lastSuccess.set(node+'|live',time)
    if(!select.matches(':focus')||select.options.length===1){
     select.replaceChildren(new Option('全部节点',''),...Array.from(new Set([...d.nodes,...(node?[node]:[])]),n=>new Option(n,n)))
     select.value=node
    }
    $('enSource').textContent=`${d.source} · 更新于 ${stamp(time)} · 每 30 秒刷新`
    box.innerHTML=`<strong>${num(d.power_w)} <small>W</small></strong><small>已观测 ${d.observed_cards}/${d.expected_cards??'?'} 卡 · ${quality(d)}<br>${d.latest_ms?stamp(d.latest_ms):'暂无采样'}</small>`
    timer=setTimeout(live,30000)
   }catch(error){
    if(signal.aborted)return
    $('enSource').textContent='实时查询失败'
    showError(box,'live',error)
   }
   if(!end){
    end=Math.floor((time??Date.now())/5000)*5000
    trend()
    load('today',signal)
    if(cap.advanced)load('month',signal)
   }
  }
  live()
 }


 async function taskList(signal){
  const jobs=await get('jobs',null,signal)
  if(signal.aborted)return
  const body=$('enBody')
  if(!jobs.length){
   body.innerHTML=`<section class="en-panel"><h2>暂无任务能耗记录</h2><p>先为端点绑定 GPU，再创建评估或压测任务。旧任务缺少设备证据时无法追溯用电。</p>
    <div class="en-row"><button class="btn" data-view="endpoints">绑定硬件</button><button class="btn" data-view="jobs">评估任务中心</button><button class="btn" data-view="perf">性能压测中心</button></div></section>`
   return
  }
  body.innerHTML=`<section class="en-panel"><div class="en-row"><label>最近任务 <select id="enJob">${jobs.map(j=>
   `<option value="${esc(j.kind+'/'+j.jid)}">${j.kind==='eval'?'评估':'压测'} · ${esc(j.jid)} · ${j.units} 段 · ${stamp(j.latest)}</option>`).join('')}</select></label>
   <a class="btn" id="enOriginal" target="_blank" rel="noopener">查看原报告</a></div><div id="enDetail"></div></section>`
  const select=$('enJob')
  if(jobs.some(j=>j.kind+'/'+j.jid===job))select.value=job
  select.onchange=()=>{
   job=select.value
   const j=jobs[select.selectedIndex]
   $('enOriginal').href=j.kind==='eval'?'/?report='+enc(j.jid):'/api/perf/jobs/'+enc(j.jid)+'/report.html'
   render($('enDetail'),j.kind,j.jid)
  }
  select.onchange()
 }
 function comparison(signal){
  const body=$('enBody')
  if(!cap.advanced){body.textContent='高级对比未开启';return}
  body.innerHTML=`<section class="en-panel"><div class="en-row"><h2>执行窗口</h2><button class="btn" data-tab="jobs">选择任务窗口</button></div>
   <div id="enCart"></div><div class="en-row"><label>实验变量 <select id="enAxis">
    <option value="concurrency">并发</option><option value="hardware">硬件</option><option value="precision">精度</option>
    <option value="engine">推理引擎</option><option value="strategy">部署策略</option></select></label>
    <button class="btn btn-primary" id="enCompare">比较已选窗口</button></div><div id="enComparison"></div></section>`
  const select=$('enAxis'),button=$('enCompare'),out=$('enComparison')
  let request
  function update(){
   request?.abort()
   out.replaceChildren()
   button.disabled=cart.length<2
   $('enCart').innerHTML=cart.map((c,i)=>`<div class="en-row"><b>${i+1}. ${esc(c.job_id)} / ${esc(c.unit_id)}</b>
    <div>${i?`<button class="btn" data-base="${i}">设为基准</button>`:'当前基准'} <button class="btn" data-remove="${i}">移除</button></div></div>`).join('')||'在任务明细中选择 2–4 个执行窗口，首项默认为基准。'
  }
  select.value=axis
  select.onchange=()=>{axis=select.value;update()}
  $('enCart').onclick=e=>{
   const {base,remove}=e.target.dataset
   if(base)cart.unshift(...cart.splice(+base,1))
   else if(remove)cart.splice(+remove,1)
   else return
   update()
  }
  update()
  button.onclick=async()=>{
   request=new AbortController()
   const current=AbortSignal.any([signal,request.signal])
   button.disabled=true
   out.textContent='正在比较…'
   try{
    const data=await get('compare',{units:cart,axis,baseline_index:0},current)
    if(current.aborted)return
    const valid=data.comparable&&!data.uncertain&&data.winner!=null
    const summary=valid?`单位能耗最低 · 窗口 ${data.winner+1}`:data.uncertain?'差异不足，建议复测':'仅作观察 · '+(data.differences.length?reasons(data.differences):'缺少合格轮次或归属证据')
    out.innerHTML=`<p>${summary}</p>`+table(['窗口','Token/s','J/token','tokens/J','kWh/百万 Token','相对基准节省','限制'],data.observations.map((x,i)=>[
     i+1,num(x.ratio?.tokens_per_s),num(x.ratio?.j_per_token,4),num(x.ratio?.tokens_per_j,4),num(x.ratio?.kwh_per_million,4),
     valid?percent(x.saving):'—',reasons([...new Set([...x.reasons,...(x.group?.reasons||[])])])]))
   }catch(error){if(!current.aborted)out.textContent=error.message}
   finally{if(!current.aborted)button.disabled=false}
  }
 }
 function sensors(info){
  return `<p>核验时间 ${stamp(info.checked_at)}</p>`+(info.cards.length?table(['设备','型号','累计能量','功率','抓取周期 s','刷新周期 s','建议最短 s'],
   info.cards.map(d=>[esc(d.node)+' GPU '+d.gpu_index,esc(d.model),d.counter?'有':'缺失',d.power?'有':'缺失',num(d.scrape_s),num(d.resolution_s),num(d.minimum_s)])):'未发现设备')
 }

 const input=(name,text,type='text',value='')=>`<label>${text}<input name="${name}" required type="${type}" value="${value}" step="any"></label>`
 const form=(name,title,extra)=>`<details><summary>${title}</summary><form id="${name}" class="en-grid">${input('name','名称（英文或数字）')}${input('expected_version','当前版本，新增填 0','number','0')}${input('from_ms','起始 · 北京时间','datetime-local')}${input('to_ms','结束 · 北京时间','datetime-local')}${extra}<button class="btn btn-primary">保存新版本</button></form><div id="${name}List"></div></details>`
 async function settings(kind,signal){
  const data=await get(kind,null,signal)
  if(signal.aborted)return
  $(kind+'List').innerHTML=table(['名称','版本','有效时段 / 样本窗口','数值'],data.map(x=>[esc(x.name),x.version,stamp(x.from_ms)+' – '+stamp(x.to_ms),kind==='tariffs'?esc(x.price+' '+x.currency+'/kWh'):num(x.idle_w)+' W']))
 }
 async function manage(signal){
   const [jobs,ops]=await Promise.all([get('jobs',null,signal),get('operations',null,signal)])
   if(signal.aborted)return
   const state=Object.values(ops),sum=k=>state.reduce((s,x)=>s+x[k],0)
   $('enBody').innerHTML=`<div class="en-panel"><div class="en-row"><h2>计量概览</h2><button class="btn" id="enProbe" ${cap.enabled?'':'disabled'}>核验采集指标</button></div>
   ${cards([['采集服务',cap.enabled?'运行中':'未启用'],['最近任务',jobs.length],['等待采集',sum('queue')],['采样存储 MiB',num(sum('storage_bytes')/1048576)]])}
   <p>${cap.enabled?'数据源 · '+esc(cap.source)+'　抓取间隔 '+cap.step_s+' s':'当前仅可查看历史。启动时设置 HETERO_ENERGY_ENABLED=1 可启用新任务计量。'}</p>
   <p>${state.flatMap(x=>x.warnings).map(status).join(' ')}</p><div id="enSensors"></div>
   <details><summary>队列与数据质量</summary>${table(['类型','等待最久 s','查询次数','回收租约','质量分布','失败原因'],Object.entries(ops).map(([k,x])=>[k,num(x.oldest_s),x.queries,x.recovered,esc(JSON.stringify(x.quality)),esc(JSON.stringify(x.errors))]))}</details></div>
   ${cap.advanced?`   <div class="en-panel"><h2>常驻基线与电价</h2><p>只使用已核验的空闲窗口。电费仅含 GPU，用于情景测算。</p>
   ${form('baselines','常驻空闲基线',input('endpoint_id','端点 ID')+input('evidence_ref','空闲证据编号'))}
   ${form('tariffs','固定电价',input('price','单价 / kWh','number')+input('currency','币种','text','CNY')+input('source','来源'))}</div>`:'<p>高级对比和基线、电价设置尚未开启。</p>'}`
   const probe=$('enProbe'),output=$('enSensors')
   if(cap.cards)output.innerHTML=sensors(cap)
   probe.onclick=async()=>{
    probe.disabled=true
    output.textContent='核验中…'
    try{
     const info=await get('capabilities?refresh=true',null,signal)
     if(signal.aborted)return
     cap=info
     output.innerHTML=sensors(info)
    }catch(error){
     if(!signal.aborted)output.textContent=error.message+(cap.checked_at?' · 上次成功 '+stamp(cap.checked_at):'')
    }finally{probe.disabled=false}
   }
   if(!cap.advanced)return
   for(const kind of ['tariffs','baselines']){
    settings(kind,signal).catch(e=>{if(!signal.aborted)$(kind+'List').textContent=e.message})
    $(kind).onsubmit=actions($('view-energy'),async ev=>{
     ev.preventDefault()
     const body=Object.fromEntries(new FormData(ev.target))
     for(const k of ['from_ms','to_ms'])body[k]=Date.parse(body[k]+'+08:00')
     if(kind==='tariffs')body.timezone='Asia/Shanghai'
     await get(kind,body,signal);await settings(kind,signal)
    })
   }

 }
 async function daily(){
  const box=$('energyDaily')
  box.hidden=false
  box.innerHTML='<button type="button" class="btn">查看近七日 GPU 用电量</button><div></div><p role="status" data-error></p>'
  box.querySelector('button').onclick=actions(box,async()=>{
   const end=Math.floor((Date.now()+28800000)/86400000)*86400000-28800000
   const out=box.querySelector('div')
   out.textContent='读取设备历史，首次生成需要一些时间…'
   const data=await poll({from_ms:end-7*86400000,to_ms:end,daily:true})
   out.innerHTML=table(['日期','完整电量 Wh','覆盖率','质量'],data.days.map(x=>[`<button class="btn" data-day="${x.from_ms}">${stamp(x.from_ms).split(' ')[0]}</button>`,num(x.measurement.energy_wh),num(x.measurement.coverage_all*100)+'%',status(x.measurement.quality)]))
   out.onclick=e=>{if(e.target.dataset.day){changeView('cluster');$('cm-history').click();$('cm-metric').value='energy';$('cm-range').value='0';const t=Number(e.target.dataset.day);for(const [id,d] of [['start',t],['end',t+86400000]])$('cm-'+id).value=new Date(d+28800000).toISOString().slice(0,16);$('cm-load').click()}}
  })
 }
 window.energyUI={render,clear,status,history,fields,policy}
 window.addEventListener('perf-view',e=>{if(e.detail==='energy')center();else stop()})
 document.addEventListener('visibilitychange',()=>{
  if($('view-energy').hidden||!['overview','jobs'].includes(tab))return
  if(document.hidden)stop()
  else center(tab)
 })
 const initialConfig=get('capabilities')
 if(location.hash==='#energy')changeView('energy')
 initialConfig.then(info=>{
  if(!page)cap=info
  if(info.eval)$('evalEnergyPolicy').innerHTML=fields()
  if(info.advanced&&info.eval)daily()
 }).catch(()=>{})
})()
