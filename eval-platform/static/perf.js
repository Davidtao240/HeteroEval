(() => {
const root=document.querySelector('#view-perf'), q=s=>root.querySelector(s)
const esc=escapeHtml, n=x=>x==null?'—':Number(x.toFixed(2)).toLocaleString('zh-CN')
const dt=t=>new Date(t*1000).toLocaleString('zh-CN',{timeZone:'Asia/Shanghai',hour12:false})
const label={draft:'草稿',ready:'待启动',running:'运行中',pausing:'暂停中',paused:'已暂停',stopping:'停止中',completed:'已完成',stopped:'已停止',budget:'预算用尽',interrupted:'已中断',protected:'保护停止',failed:'失败'}
const mode={fixed:'固定并发',staircase:'阶梯加压',sustained:'持续压测',context:'上下文阶梯',matrix:'二维矩阵'}
const button=(id,text,primary=false)=>`<button type="button" class="btn ${primary?'btn-primary':''}" data-p="${esc(id)}">${esc(text)}</button>`
const opts=map=>Object.entries(map).map(([k,v])=>`<option value="${esc(k)}">${esc(v)}</option>`).join('')
const table=(heads,rows)=>`<div class="pf-scroll"><table><thead><tr>${heads.map(h=>`<th>${esc(h)}</th>`).join('')}</tr></thead><tbody>${rows.map(row=>`<tr>${row.map(cell=>`<td>${cell}</td>`).join('')}</tr>`).join('')}</tbody></table></div>`
let feed,timer,current,all=[],page=0,ticks=[],draft,editId,configs,charts=[],epoch=0
const active=j=>['running','pausing','stopping'].includes(j.state)
async function call(path,method='GET',payload) {
 const res=await fetch('/api/perf/'+path,{method,headers:{'Content-Type':'application/json'},body:JSON.stringify(payload)})
 if(!res.headers.get('content-type')?.includes('application/json')){
  throw Error(`压测接口 ${path.split('?')[0]} 返回 HTTP ${res.status}，响应格式异常，请检查平台后端日志`)
 }
 const v=await res.json()
 if(!res.ok)throw Error(Array.isArray(v.detail)?v.detail.map(e=>e.loc.slice(1).join('.')+' '+e.msg).join(' · '):v.detail)
 return v
}
function close(){
 epoch++
 feed?.close();clearInterval(timer)
 charts.forEach(c=>c.dispose());charts=[]
}
function path(id=''){history.replaceState(null,'',location.pathname+location.search+(id?'#perf/'+id:''))}
function layout(title,tools,body){
 root.innerHTML=`<div class="pf-head"><h1>${esc(title)}</h1><div class="pf-actions">${tools}</div></div>${body}`
}
function listRows(){
 let rows=all.filter(j=>(!q('#pfState').value||q('#pfState').value===j.state)&&
 (!q('#pfMode').value||j.config.mode===q('#pfMode').value)&&
 (!q('#pfDate').value||new Date((j.created+28800)*1000).toISOString().slice(0,10)===q('#pfDate').value)&&
 [j.id,j.config.name,j.config.endpoint_id,j.preview.caps.model].join(' ').toLowerCase().includes(q('#pfFind').value.toLowerCase()))
 let subset=rows.slice(page*20,page*20+20)
 q('#pfRows').innerHTML=(subset.length?table(['任务 / 数据集','模型与硬件','模式 / 档位','状态 / 进度','目标 / 在途峰值','集群 tok/s','成功率','操作'],subset.map(j=>{
  const p=j.config,c=j.preview.caps,m=j.summary||{}
  return [`<strong>${esc(p.name)}</strong><small>${j.id} · ${esc(p.workload.kind==='dataset'?p.workload.dataset_id:'合成')}</small>`,
   esc(c.model)+`<small>${esc(c.hardware)} · ${esc(c.precision)}</small>`,
   mode[p.mode]+'<small>'+(p.input_lengths?.length?p.input_lengths.length+' 种长度 × ':'')+p.levels.join(' → ')+'</small>',`<b>${label[j.state]}</b><small>${j.cursor}/${j.preview.stages} 档 · ${n(j.used_s)} s</small>`,
   n(m.target)+' / '+n(m.peak),n(m.throughput),m.success_pct==null?'—':n(m.success_pct)+'%',
   button('show:'+j.id,active(j)?'监控':'详情')+button('copy:'+j.id,'复制')+(!active(j)&&!['paused','interrupted'].includes(j.state)?button('del:'+j.id,'删除'):'')]
 })):`<div class="pf-empty">暂无匹配任务。新建后先保存并预检，确认启动才会发送正式请求。</div>`)+
 `<div class="pf-actions">${rows.length} 个任务 · 第 ${page+1} 页 ${page?button('prev','上一页'):''}${(page+1)*20<rows.length?button('next','下一页'):''}</div>`
}
// Local, read-only preview. Never use historical samples as a safety signal.
async function previewCSV(file, el){
 const lines=(await file.text()).replace(/^\uFEFF/,'').trim().split(/\r?\n/)
 const names=lines.shift().split(',').map(x=>x.trim().toLowerCase().replace(/ \[.*\]$/,''))
 const header=(a,b)=>names.indexOf(names.includes(a)?a:b)
 const idx=header('index','gpu'),used=header('used','memory.used'),free=header('free','memory.free'),time=header('received','timestamp')
 if(Math.min(idx,used,free,time)<0)throw Error('需要带列名的 GPU CSV，包含采样时间、卡号、已用及空闲显存（MiB）')
 const cards=new Map()
 let invalid=0
 for(const line of lines){
  const parts=line.split(',').map(x=>x.trim())
  if(parts.length!==names.length||!parts[time]||![idx,used,free].every(i=>parts[i]&&Number.isFinite(+parts[i])&&+parts[i]>=0)){
   invalid++;continue
  }
  const k=+parts[idx],u=+parts[used],f=+parts[free]
  let r=cards.get(k)||{count:0,high:0,low:Infinity}
  r.count++
  r.high=Math.max(r.high,u)
  if(f<r.low){r.low=f;r.when=parts[time]}
  cards.set(k,r)
 }
 if(!cards.size)throw Error('没有有效的显存读数，请检查文件和单位')
 el.innerHTML='<p>仅本地回看，不写入任务或用于保护。已跳过 '+invalid+' 行。</p>'+table(['卡号','有效样本','最高已用 MiB','最低空闲 MiB','最低空闲时刻'],Array.from(cards,([i,r])=>[i,r.count,n(r.high),n(r.low),esc(r.when)]))
}
async function home(){
 close();path();current=null;page=0
 layout('性能压测中心',button('sensors','LAB02 实时监控')+button('new','＋ 新建压测',true),`<div class="pf-panel"><div class="pf-actions"><input id="pfFind" placeholder="搜索任务、模型或端点"><select id="pfState"><option value="">全部状态</option>${opts(label)}</select><select id="pfMode"><option value="">全部模式</option>${opts(mode)}</select><input id="pfDate" type="date" aria-label="日期"></div><div id="pfRows"></div></div>`)
 root.querySelectorAll('input,select').forEach(e=>e.oninput=()=>{page=0;listRows()})
 root.insertAdjacentHTML('beforeend','<details class="pf-panel"><summary>回看历史 GPU CSV · 仅本机读取</summary><input id="pfImport" type="file" accept=".csv" aria-label="导入显存记录"><div id="pfHistory"></div></details>')
 q('#pfImport').onchange=async ev=>{
  const file=ev.target.files[0],el=q('#pfHistory')
  if(file)try{await previewCSV(file,el)}catch(e){el.textContent=e.message}
 }
 const ver=epoch
 async function refresh(){const jobs=await call('jobs');if(epoch===ver){all=jobs;listRows()}}
 await refresh();if(epoch===ver)timer=setInterval(()=>refresh().catch(err=>toast(err.message,true)),4000)
}
function field(k,title,v='',type='text'){
 const el=typeof type==='object'?`<select name="${k}">${opts(type)}</select>`:`<input name="${k}" type="${type}" step="any" value="${esc(v)}">`
 return `<label>${esc(title)}${el}</label>`
}
const num=(k,title,v)=>field(k,title,v,'number')
const check=(k,title)=>`<label><span><input type="checkbox" name="${k}"> ${esc(title)}</span></label>`
async function form(p={},id=null){
 close();editId=id
 const [e,d]=await Promise.all([api('/api/endpoints'),api('/api/datasets')])
 configs=e.endpoints
 let s=p.stage||{},g=p.generation||{},w=p.workload||{},b=p.budget||{},dp=p.deployment||{}
 layout('新建性能压测',button('home','返回列表'),`<form id="pfForm" class="pf-panel">
 <div class="pf-steps"><span>01 选择服务</span><span>02 配置负载</span><span>03 核对计划</span></div>
 <fieldset><legend>01　选择模型服务</legend><div class="pf-grid">
 ${field('name','任务名称',p.name||'LAB02-H-阶梯-01')}
 ${field('endpoint_id','参评端点','',Object.fromEntries(e.endpoints.map(x=>[x.id,x.name])))}
 </div><p id="pfEp"></p>
 <h3>部署信息（选填）</h3>
 <p>仅记录测试环境，不会改变模型部署。${button('h','填入 H 组历史配置')}</p>
 <div class="pf-grid pf-deploy">${num('dp','副本 DP',dp.dp??'')}${num('tp','每副本卡数 TP',dp.tp??'')}
 ${num('parallel','每副本槽位 Parallel',dp.parallel??'')}${num('mtp_max','草稿上限 MTP',dp.mtp_max??'')}
 ${num('context_per_slot','每槽上下文',dp.context_per_slot??'')}${field('label','版本 / GPU 分组',dp.label||'')}</div>
 ${window.perfGPU?.form(p)||'<p>当前仅采集客户端数据，未启用硬件保护。</p>'}
 </fieldset>
 <fieldset hidden><legend>02　设置发压计划</legend><div class="pf-grid">
 ${field('mode','模式','',mode)}${field('levels','并发序列或 起点:终点:步长',(p.levels||[1,2,4,6,8]).join(','))}
 ${field('lengths','目标输入长度（1K = 1024 Token）',p.input_lengths?.length?p.input_lengths.join(','):'4K,16K,32K,64K,128K')}
 ${num('tolerance','输入长度容差 %（0 为精确匹配）',p.input_tolerance_pct??5)}
 ${field('end','每档结束条件','',{requests:'固定题数',time:'固定时间'})}
 ${num('count','正式请求 / 档',s.count??20)}${num('seconds','持续秒数 / 档',s.seconds??180)}${num('rounds','轮次',p.rounds??1)}
 ${num('warmup_count','预热条数 / 档',s.warmup_count??1)}${num('cooldown_s','档间冷却 s',s.cooldown_s??15)}
 ${field('dataset','数据源','',{'synthetic':'合成文本（近似长度）',...Object.fromEntries(d.datasets.map(x=>[x.name,x.name+' · '+x.count]))})}
 ${field('template','模板','',Object.fromEntries(d.prompt_templates.map(x=>[x.name,x.name])))}
 ${check('cycle','循环使用样本')}${check('grade','数学 / 选择题判分')}
 ${num('input_tokens','合成输入目标 Token',w.input_tokens??1024)}${num('prefix','共享前缀比例 0–1',w.shared_prefix??0)}
 ${field('think','思考模式','',{no_think:'关闭思考',default:'模型默认',think:'开启思考'})}
 ${num('max_tokens','输出上限',g.max_tokens??3072)}${num('temperature','Temperature',g.temperature??0)}
 ${num('top_p','Top P',g.top_p??1)}${num('seed','Seed',g.seed??42)}${num('timeout_s','单请求超时（5–1200 秒）',g.timeout_s??180)}
 </div><p class="pf-alert" id="pfLong" hidden>合成文本按词数估算。每档固定请求数，以服务端 prompt_tokens（含模板）逐条核验。输入序列用逗号分隔，容差 0–10%。缺失、超差或请求失败即停止。请先确认每槽上下文。</p><h3>预算与保护</h3><div class="pf-grid">
 ${num('max_requests','请求总上限（含预热）',b.max_requests??1000)}${num('max_runtime_s','总运行上限 s',b.max_runtime_s??3600)}
 ${num('max_output_tokens','累计输出软上限（可选）',b.max_output_tokens??'')}
 ${field('deadline','维护截止（本地时间）','','datetime-local')}
 ${num('ttft','首字 P95 告警 ms',p.ttft_limit_ms??5000)}${num('failure','最近 100 条失败率上限 %',p.failure_limit_pct??1)}
 </div><div class="en">${energyUI.fields(p.energy_policy)}</div></fieldset><fieldset hidden><legend>03　审核计划</legend><div id="pfReview"></div></fieldset>
 <div class="pf-actions" id="pfNav"></div></form>`)
 const f=q('form'),el=f.elements
 for(const [k,example] of Object.entries({dp:'2',tp:'4',parallel:'3',mtp_max:'2',context_per_slot:'262144',label:'H 组 · GPU 0–3 / 4–7'})){
  el.namedItem(k).placeholder='例如 '+example
 }
 el.max_output_tokens.placeholder='留空则不设累计上限'
 if(p.window_end){
  const date=new Date(p.window_end*1000)
  el.deadline.value=new Date(date.getTime()-date.getTimezoneOffset()*60000).toISOString().slice(0,16)
 }
 f.onsubmit=ev=>ev.preventDefault()
 for(const [k,v] of Object.entries({endpoint_id:p.endpoint_id||configs.find(x=>x.id.endsWith('lab02-lab'))?.id,mode:p.mode||'staircase',end:s.end_by,dataset:w.kind==='synthetic'?'synthetic':w.dataset_id||'math_reasoning_core',template:w.template_id,think:g.thinking_mode}))if(v)el.namedItem(k).value=v
 el.cycle.checked=!!w.cycle;el.grade.checked=w.grade!==false
 window.perfGPU?.bind(f,p)
 el.endpoint_id.onchange=async()=>{
  const selected=el.endpoint_id.value
  const c=await call('capabilities?endpoint_id='+encodeURIComponent(selected))
  if(selected!==el.endpoint_id.value||!f.isConnected)return
  q('[data-p=h]').hidden=c.resource!=='lab02'
  if(el.source){
   if(c.resource!=='lab02')el.source.value=''
   el.source.closest('label').hidden=c.resource!=='lab02'
   el.source.onchange()
  }
  q('#pfEp').textContent=`${c.model} · ${c.hardware} · ${c.precision} · ${c.has_key?'已配置 Key':'未配置 Key'} · 普通评估上限 ${c.normal} · 压测上限 ${c.limit} · 服务组 ${c.resource}`
 }
 if(el.endpoint_id.value)await el.endpoint_id.onchange()
 function syncPlan(){
  const long=['context','matrix'].includes(el.mode.value)
  if(long){el.end.value='requests';el.dataset.value='synthetic'}
  const timed=el.end.value==='time',synthetic=el.dataset.value==='synthetic'
  const hide=(k,hidden)=>el.namedItem(k).closest('label').hidden=hidden
  hide('end',el.mode.value!=='staircase')
  hide('lengths',!long);hide('tolerance',!long)
  q('#pfLong').hidden=!long
  hide('dataset',long)
  hide('count',timed);hide('seconds',!timed)
  hide('input_tokens',!synthetic||long);hide('prefix',!synthetic)
  for(const k of ['template','cycle','grade'])hide(k,synthetic)
  if(timed&&!synthetic)el.cycle.checked=true
  el.cycle.disabled=timed
  el.levels.parentNode.firstChild.textContent=['matrix','staircase'].includes(el.mode.value)?'并发序列或 起点:终点:步长':'并发度'
 }
 el.dataset.onchange=()=>{const ds=d.datasets.find(x=>x.name===el.dataset.value);if(ds)el.template.value=d.prompt_templates.find(x=>x.task_type===ds.task_type)?.name||'';syncPlan()}
 el.end.onchange=syncPlan
 el.mode.onchange=()=>{
  if(['context','matrix'].includes(el.mode.value)){
   el.levels.value=el.mode.value==='matrix'?'1,2,4,6':'6'
   el.count.value=6;el.max_tokens.value=512;el.timeout_s.value=1200
  }else if(el.mode.value!=='staircase'){
   el.levels.value='1';el.end.value=el.mode.value==='fixed'?'requests':'time'
   el.cycle.checked=el.mode.value==='sustained'
  }
  syncPlan()
 }
 syncPlan()
 step(0)
}
function read(){
 const f=q('form'),v=Object.fromEntries(new FormData(f)),nums=keys=>Object.fromEntries(keys.split(' ').map(k=>[k,v[k]===''?null:Number(v[k])]))
 v.cycle=v.dataset!=='synthetic'&&f.elements.cycle.checked
 if(v.dataset==='synthetic')v.grade=false
 else {v.input_tokens=1024;v.prefix=0}
 if(v.end==='time')v.count=20
 else v.seconds=180
 if(v.levels.includes(':')&&v.levels.split(':').length!==3)throw Error('并发范围需填写起点、终点和步长')
 let levels=v.levels.split(/[,，]/).map(Number)
 if(v.levels.includes(':')){
  const [a,b,s]=v.levels.split(':').map(Number)
  if(![a,b,s].every(Number.isInteger)||s<1||a>b||a<1||b>32)throw Error('并发范围无效')
  levels=[];for(let i=a;i<b;i+=s)levels.push(i);levels.push(b)
 }
 const axes={}
 if(['context','matrix'].includes(v.mode)){
  axes.input_lengths=v.lengths.split(/[,，]/).map(item=>{
   const match=item.trim().match(/^(\d+)(k?)$/i)
   if(!match)throw Error('输入长度示例：4096,16K,32K')
   return Number(match[1])*(match[2]?1024:1)
  })
  if(v.tolerance==='')throw Error('请填写容差，0 表示精确匹配')
  axes.input_tolerance_pct=+v.tolerance
  v.input_tokens=axes.input_lengths[0]
  v.cycle=false
 }
 return {...axes,energy_policy:energyUI.policy(v),name:v.name,endpoint_id:v.endpoint_id,mode:v.mode,levels,rounds:+v.rounds,
 deployment:{...nums('dp tp parallel mtp_max context_per_slot'),label:v.label,source:'manual'},
 stage:{end_by:v.end,...nums('count seconds warmup_count cooldown_s')},
 generation:{thinking_mode:v.think,...nums('temperature top_p max_tokens seed timeout_s')},
 workload:{kind:v.dataset==='synthetic'?'synthetic':'dataset',dataset_id:v.dataset,template_id:v.template,cycle:!!v.cycle,grade:!!v.grade,input_tokens:+v.input_tokens,shared_prefix:+v.prefix},
 budget:nums('max_requests max_runtime_s max_output_tokens'),window_end:v.deadline?Date.parse(v.deadline)/1000:null,ttft_limit_ms:+v.ttft,failure_limit_pct:+v.failure,
 telemetry:window.perfGPU?.read(v)}
}
function review(info,p){
 return `<h3>${esc(p.name)} · ${esc(info.caps.model)}</h3><p>并发 ${p.levels.join(' → ')}　× ${p.rounds} 轮，合计 ${info.stages} 档</p>
 ${info.cells?`<h3>每轮计划 · 输入长度 × 并发</h3><p>正式目标共 ${n(info.target_tokens)} Token · 最大单批 ${n(info.peak_batch)} Token · 容差 ±${p.input_tolerance_pct}%</p>${table(['顺序','输入 Token','并发','目标输入 / 批'],info.cells.map(([size,c],i)=>[i+1,n(size),c,n(size*c)]))}`:''}
 <p>正式 ${info.count??'按时间补充'} 条　预热 ${info.warm} 条　请求预算 ${p.budget.max_requests} 条　运行上限 ${p.budget.max_runtime_s} 秒</p>
 <p>普通上限 ${info.caps.normal}　压测上限 ${info.caps.limit}　配置槽位 ${info.slots??'未知'}　磁盘余量 ${info.disk_mib} MiB</p>
 <div class="pf-alert">${info.notes.map(esc).join('<br>')}</div><details><summary>配置快照 · ${info.hash}</summary><pre>${esc(JSON.stringify(p,null,2))}</pre></details>`
}
async function step(i){
 if(i===2){
  draft=read()
  q('#pfReview').innerHTML=review(await call('plans/preview','POST',draft),draft)
 }
 root.querySelectorAll('fieldset').forEach((v,k)=>v.hidden=i!==k)
 root.querySelectorAll('.pf-steps span').forEach((v,k)=>i===k?v.setAttribute('aria-current','step'):v.removeAttribute('aria-current'))
 window.scrollTo(0,0)
 q('#pfNav').innerHTML=(i?button('step:'+(i-1),'上一步'):'')+(i===2?button('save','仅保存草稿',true):button('step:'+(i+1),i?'预览计划':'配置负载',true))
}

function stages(rows,compare=false){
 return table(['档 / 轮','目标输入 / 实测范围','目标 / 峰值','平均在途','满载%','成功 / 发送','TTFT P95','TPOT P95','均速','整批 tok/s','耗时 s','判对 / 已判','截断','详情'],rows.map(r=>[
  r.stage+' / '+r.round+(r.partial?' · 部分':''),r.target_input?n(r.target_input)+' / '+n(r.input_min)+'–'+n(r.input_max)+(r.input_verified?' ✓':' 未通过'):'—',r.target+' / '+r.peak,n(r.avg_active),n(r.full_pct),r.success+' / '+r.sent,n(r.ttft_p95),n(r.tpot_p95),n(r.tps_avg),n(r.throughput),n(r.seconds),r.passed+' / '+r.graded,r.cut,button((compare?'otherReq:':'req:')+r.attempt,'请求')]))
}
function breakdown(rows){
 if(!rows.length)return ''
 const keys={ttft:'首段 ms',visible:'可见正文 ms',wait_ms:'平台准备 ms',latency:'完整耗时 ms',tpot:'TPOT ms/token',tps:'单请求 tok/s',input_tokens:'输入 Token',tokens:'输出 Token'}
 return '<h3>延迟分布与样本质量</h3><p>均值和分位数仅使用各指标的有效样本。P99 至少需 100 条有效记录。缺少用量时不计算精确集群吞吐。</p>'+
  table(['档 / 轮','指标','有效样本','均值','中位数','P95','P99'],rows.flatMap(r=>Object.entries(keys).map(([k,v])=>[
    r.stage+' / '+r.round+(r.partial?' · 部分':''),v,n(r[k+'_n']),n(r[k+'_avg']),n(r[k+'_p50']),n(r[k+'_p95']),n(r[k+'_p99'])
  ])))+
  table(['档','输出总量','成功 req/s','稳态 tok/s','排空 s','规则通过率 %','截断率 %','失败 / 取消','同批显存峰值 MiB','能耗 Wh / 千 Token'],rows.map(r=>[
    r.stage,r.usage_n===r.success?n(r.tokens):'用量不全',n(r.rps),n(r.steady_tok_s),n(r.drain_s),r.graded?n(100*r.passed/r.graded):'—',r.finish_n?n(100*r.cut/r.finish_n):'—',esc(Object.entries(r.errors).map(([k,v])=>k+' × '+v).join(' · ')||'无'),n(r.gpu?.peak_mib),n(r.gpu?.wh_per_1k)
  ]))
}
function draw(rows,live){
 const keys=live?['active','recent_tps','ttft_p95','failed']:['throughput','tps_avg','ttft_p95','success_pct']
 const titles=live?['在途请求','近 30 秒完成量 · tok/s','首字 P95 · ms','本档失败数']:['整批吞吐 · tok/s','单请求均速 · tok/s','首字 P95 · ms','成功率 · %']
 if(!window.echarts){q('#pfPlots').textContent='图表库未加载，请查看下方数据表';return}
 keys.forEach((key,i)=>{
  const chart=charts[i] ||= echarts.init(q('#pfPlot'+i))
  chart.setOption({animation:false,title:{text:titles[i],textStyle:{fontSize:13,color:'#254365'}},grid:{left:55,right:25,top:44,bottom:32},tooltip:{trigger:'axis'},xAxis:{type:'category',data:rows.map(r=>live?dt(r.at).split(' ').pop():(r.target_input?r.target_input+' × ':'')+r.target+' 路 R'+r.round)},yAxis:{type:'value'},series:[{type:'line',data:rows.map(r=>r[key]??null),color:['#2863f6','#079884','#cb761c','#7253bc'][i],areaStyle:{opacity:.06}}]})
 })
}
function update(data){
 const {job:j,live:l,events,stages:rows}=data
 current=j
 const a=active(j),m=a?l:rows[rows.length-1]||{}
 let actions=button('home','← 返回压测中心')+button('copy:'+j.id,'复制')
 if(['draft','ready','paused','interrupted'].includes(j.state)){
  if(j.state==='draft')actions+=button('edit','编辑')
  actions+=button('preflight',j.config.telemetry.source?'只读预检':'本地预检')+(j.state==='draft'?button('probe','单次探测'):'')
  if(j.state==='ready')actions+=button('start','确认启动',true)
 }
 if(j.state==='running')actions+=button('pause','暂停')
 if(a||j.state==='paused')actions+=button('stop','停止')
 q('#pfControls').innerHTML=actions+`<a class="btn" target="_blank" rel="noopener" href="/api/perf/jobs/${j.id}/report.html">查看工程报告</a><a class="btn" href="/api/perf/jobs/${j.id}/export">下载报告与 CSV</a>`
 q('#pfStatus').textContent=`${label[j.state]}${l.phase?' · '+l.phase:''}${l.target_input?' · 目标输入 '+n(l.target_input)+' Token':''} · 已完成 ${j.cursor}/${j.preview.stages} 档 · 已发 ${j.spent} 条 · ${dt(j.updated)}`
 q('#pfCards').innerHTML=[['目标 / '+(a?'在途':'峰值'),n(m.target)+' / '+n(a?m.active:m.peak)],[a?'近 30s tok/s':'末档集群 tok/s',n(a?m.recent_tps:m.throughput)],['TTFT P95 ms',n(m.ttft_p95)],['TPOT P95 ms',n(m.tpot_p95)],['成功率 %',n(m.success_pct)],['用量覆盖数 / 成功',n(m.usage_n)+' / '+n(m.success)]].map(([t,v])=>`<div>${t}<strong>${v}</strong></div>`).join('')
 q('#pfEvents').innerHTML=events.slice(-5).reverse().map(e=>`<small>${dt(e.time)}　${esc(e.message)}</small>`).join('')
 q('#pfResults').innerHTML=rows.length?stages(rows)+breakdown(rows):'<p>暂无完整档位</p>'
 if(a){ticks.push({...l,at:Date.now()/1000});ticks=ticks.slice(-900)}
 draw(a?ticks:rows.filter(r=>!r.partial),a)
 window.perfGPU?.update(data)
}
function showEnergy(id,ver){if(epoch===ver)energyUI.render(q("#pfEnergy"),"perf",id)}
async function show(id){
 close();path(id);const ver=epoch
 const [data,jobs]=await Promise.all([call('jobs/'+id),call('jobs')])
 if(epoch!==ver)return
 all=jobs
 const j=data.job
 layout(j.config.name,'',`<div class="pf-actions" id="pfControls"></div><p id="pfStatus"></p><div id="pfCards"></div>
 <div class="pf-panel">${review(j.preview,j.config)}<div id="pfEvents"></div></div><div id="pfGPU"></div><div class="en" id="pfEnergy"></div>
 <div id="pfPlots">${[0,1,2,3].map(i=>`<div id="pfPlot${i}"></div>`).join('')}</div>
 <div class="pf-panel"><h3>分档结果</h3><p>TTFT 用 ms，TPOT 用 ms/token。少于 20 条时 P95 仅供参考。</p><div id="pfResults"></div><div id="pfReq"></div>
 <select id="pfCompare"><option value="">对照其他压测</option>${opts(Object.fromEntries(all.filter(x=>x.id!==id).map(x=>[x.id,x.config.name+' · '+x.id])))}</select><div id="pfOther"></div></div>`)
 q('#pfCompare').onchange=async ev=>{
  if(!ev.target.value){q('#pfOther').innerHTML='';return}
  const selected=ev.target.value
  q('#pfOther').innerHTML=''
  const other=await call('jobs/'+selected)
  if(epoch!==ver||selected!==ev.target.value)return
  q('#pfOther').innerHTML=`<p class="pf-alert">配置差异　${Object.keys(j.config).filter(k=>JSON.stringify(j.config[k])!==JSON.stringify(other.job.config[k])).join(' · ')||'无'}</p>`+review(other.job.preview,other.job.config)+stages(other.stages,true)+'<div id="pfOtherReq"></div>'+breakdown(other.stages)
 }
 ticks=[];update(data)
 if(!active(j))showEnergy(id,ver)
 else q("#pfEnergy").textContent="执行中 · 档位结束后汇总 GPU 能耗"
 if(active(j)){
  feed=new EventSource('/api/perf/jobs/'+id+'/events')
  feed.onmessage=ev=>{if(epoch!==ver)return;const snap=JSON.parse(ev.data);update(snap);if(!active(snap.job)){feed.close();showEnergy(id,ver)}}
  feed.onerror=()=>{feed.close();timer=setInterval(()=>show(id).catch(e=>toast(e.message,true)),3000)}
 }
}
async function act(op,arg){
 if(op==='sensors'){
  close()
  const ver=epoch
  layout('LAB02 · 实时监控',button('home','停止查看并返回'),'<div class="pf-panel"><h3>只读采集 · 每 2 秒刷新</h3><p>只读取八张卡的驱动指标和两个副本的槽位，不发模型请求。</p><div id="pfSensorView">正在采集…</div></div>')
  const refresh=async()=>{
   const el=q('#pfSensorView')
   if(!el||ver!==epoch)return
   try{el.innerHTML=window.perfGPU.cards(await call('sources/lab02/check','POST',{}))}
   catch(e){el.textContent=e.message+'。请在 eval-platform 目录启动 python scripts/monitor_lab02.py。'}
   if(ver===epoch)timer=setTimeout(refresh,2000)
  }
  return refresh()
 }
 if(op==='home')return home()
 if(op==='new')return form()
 if(op==='copy')return form((await call('jobs/'+arg)).job.config)
 if(op==='edit')return form(current.config,current.id)
 if(op==='show')return show(arg)
 if(op==='prev'||op==='next'){page+=op==='prev'?-1:1;return listRows()}
 if(op==='step')return step(+arg)
 if(op==='h'){
  for(const [k,v] of Object.entries({dp:2,tp:4,parallel:3,context_per_slot:262144,mtp_max:2,label:'H 历史 · GPU 0–3 / 4–7'}))q('form').elements.namedItem(k).value=v
  return
 }
 if(op==='save'){
  const saved=await call('jobs'+(editId?'/'+editId:''),editId?'PATCH':'POST',draft)
  return show(saved.id)
 }
 if(op==='del'){
  const j=all.find(x=>x.id===arg)
  if(confirm('删除 '+j.config.name+' 的 '+j.spent+' 条请求及关联结果？')&&confirm('确认永久删除此压测记录？')){
   await call('jobs/'+arg+'?confirm='+arg,'DELETE');await home()
  }
  return
 }
 const id=current.id
 if(op==='req'||op==='otherReq'){
  const other=op==='otherReq',target=other?q('#pfCompare').value:id,container=q(other?'#pfOtherReq':'#pfReq')
  const rows=await call('jobs/'+target+'/requests?attempt='+arg+'&limit=1000')
  container.innerHTML=table(['请求 ID · 最多 1000 条','样本','目标输入','状态','TTFT','TPOT','总耗时 ms','输入 / 输出','结束原因'],rows.map(r=>[r.request_id,esc(r.sample)+(r.warm?' 预热':''),n(r.target_input),esc(r.status),n(r.ttft),n(r.tpot),n(r.latency),n(r.input_tokens)+' / '+n(r.tokens),esc(r.finish||'—')]))
  return
 }
 if(op==='probe'&&!confirm('向目标模型发送一条短请求验证鉴权？'))return
 if(op==='start'&&!confirm('确认服务可用且已安排测试窗口？即将向该模型发送正式请求。'))return
 if(current.pending_check&&!confirm('请核实远程服务已排空。确认后继续？'))return
 const view=epoch
 try{
  await call('jobs/'+id+'/'+(op==='probe'?'preflight':op)+'?version='+current.version+'&probe='+(op==='probe')+'&drained='+!!current.pending_check,'POST')
 }catch(e){
  if(op==='probe'&&view===epoch)await show(id)
  throw e
 }
 if(view!==epoch)return
 return show(id)
}
root.addEventListener('click',async ev=>{
 const btn=ev.target.closest('[data-p]');if(!btn)return
 btn.disabled=true
 try{await act(...btn.dataset.p.split(':'))}catch(e){toast(e.message,true)}finally{btn.disabled=false}
})
window.addEventListener('resize',()=>charts.forEach(c=>c.resize()))
window.addEventListener('perf-view',ev=>{
 if(ev.detail==='perf'){
  const id=location.hash.match(/^#perf\/(perf-\w+)$/)?.[1]
  ;(id?show(id):home()).catch(e=>toast(e.message,true))
 }else{close();if(location.hash.startsWith('#perf/'))path()}
})
if(location.hash.startsWith('#perf/'))changeView('perf')
})()
