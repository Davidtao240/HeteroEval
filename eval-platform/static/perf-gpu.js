(() => {
const n=v=>v==null?'—':Number(v.toFixed(2)).toLocaleString('zh-CN')
const time=v=>new Date(v*1000).toLocaleTimeString('zh-CN',{timeZone:'Asia/Shanghai'})
function cards(batch){
 const rows=batch.cards
 return `<p>服务器采样 ${time(batch.at)}　时间偏差估计 ${n(batch.skew_ms)} ms · 往返 ${n(batch.round_trip_ms)} ms
 ${Math.abs(batch.skew_ms)>500||batch.round_trip_ms>1000?' · 时间精度受限':''} </p>
 <div class="pf-scroll"><table><thead><tr><th>GPU</th><th>已用 / 总量 MiB</th><th>剩余 MiB</th><th>GPU / 显存活动 %</th><th>温度 ℃</th><th>功耗 W</th><th>核心 / 显存 MHz</th></tr></thead><tbody>${rows.map(c=>`<tr><td title="${escapeHtml(c.uuid)}">${c.index} · ${escapeHtml(c.name)}</td><td><progress max="${c.total}" value="${c.used}"></progress> ${n(c.used)} / ${n(c.total)}</td><td>${n(c.free)}</td><td>${n(c.util)} / ${n(c.mem_util)}</td><td>${n(c.temp)}</td><td>${n(c.watts)}</td><td>${n(c.sm_clock)} / ${n(c.mem_clock)}</td></tr>`).join('')}</tbody></table></div>
 <p>${batch.services.map(s=>s.port+' 活跃槽位 '+(s.active==null?'未接入':s.active+' / '+s.total)).join('　')}　分发排队、KV 与 MTP 统计未接入</p>`
}
window.perfGPU={
 cards,
 form(p){const t=p.telemetry||{}
 return `<h3>资源采集与保护</h3><div class="pf-grid">
 <label>监控源<select name="source"><option value="">仅客户端</option><option value="lab02" ${t.source?'selected':''}>LAB02 · 8×P40</option></select></label>
 <label>周期 s<select name="interval_s">${[1,2,5].map(x=>`<option ${t.interval_s===x?'selected':''}>${x}</option>`).join('')}</select></label>
 <label>GPU 编号<input name="indices" value="${(t.indices||[0,1,2,3,4,5,6,7]).join(',')}"></label>
 <label>空闲预警 MiB<input name="warn_mib" type="number" value="${t.source?t.warn_mib:2048}"></label>
 <label>空闲停止 MiB<input name="stop_mib" type="number" value="${t.source?t.stop_mib:1024}"></label>
 <label>停止温度 ℃（可选）<input name="temp_c" type="number" placeholder="留空不启用温度保护" value="${t.temp_c||''}"></label></div>
 <p id="pfSensorHint"></p>
 <button type="button" class="btn" id="pfCheck">只读检查 LAB02，不发模型请求</button><div id="pfCheckResult"></div>`},
 bind(f){
  const source=f.elements.source
  source.onchange=()=>{
   const enabled=source.value==='lab02'
   for(const k of ['interval_s','indices','warn_mib','stop_mib','temp_c'])f.elements.namedItem(k).closest('label').hidden=!enabled
   f.querySelector('#pfSensorHint').textContent=enabled?'启用 LAB02 监控。测试前后各采集 30 秒，连续缺失三次暂停补充请求。':'仅记录客户端指标。当前未开启 GPU 采集和硬件保护。'
   f.querySelector('#pfCheck').hidden=!enabled
   f.querySelector('#pfCheckResult').hidden=!enabled
  }
  f.querySelector('#pfCheck').onclick=async ev=>{
   const b=ev.currentTarget,el=f.querySelector('#pfCheckResult')
   b.disabled=true;el.textContent='采集中…'
   try{el.innerHTML=cards(await api('/api/perf/sources/lab02/check','POST',{}))}
   catch(e){el.textContent=e.message}finally{b.disabled=false}
  }
 },
 read(v){
  if(!v.source)return {}
  const ids=v.indices.split(/[,，]/).map(s=>s.trim())
  if(ids.some(s=>!/^\d+$/.test(s)))throw Error('请填写 GPU 编号，多个编号用逗号分隔')
  if(!v.warn_mib||!v.stop_mib)throw Error('请填写显存预警和停止阈值，填 0 表示关闭对应保护')
  return {source:v.source,required:true,interval_s:+v.interval_s,indices:ids.map(Number),warn_mib:+v.warn_mib,stop_mib:+v.stop_mib,temp_c:v.temp_c?+v.temp_c:null}
 },
 update({gpu}){
  const el=document.querySelector('#pfGPU')
  if(!gpu||!el)return
  const b=gpu.latest,s=gpu.summary
  el.innerHTML=`<div class="pf-panel"><h3>GPU 资源 · 采样覆盖 ${n(100*s.coverage)}%</h3>
  <p>同一批次整机最高 ${n(s.peak_mib)} MiB　保护采样估算 ${n(s.energy_wh)} Wh　含基线及恢复</p>
  ${b?.cards?.length?cards(b):b?'<p class="pf-alert">等待有效采样，当前数据不可用</p>':''}
  <div class="pf-scroll"><table><thead><tr><th>卡号</th><th>最高显存 MiB</th><th>最低余量 / 时刻</th><th>平均负载 %</th><th>最高温度 ℃</th><th>平均功耗 W</th><th>有效采样</th></tr></thead>
  <tbody>${s.cards.map(c=>`<tr><td>${c.index}</td><td>${n(c.used)}</td><td>${n(c.free)} · ${c.free_at?time(c.free_at):'—'}</td><td>${n(c.util_avg)}</td><td>${n(c.temp)}</td><td>${n(c.watts_avg)}</td><td>${c.count}</td></tr>`).join('')}</tbody></table></div>
  ${(gpu.history||[]).length>1?['used','util'].map(k=>`<p>${k==='used'?'最高显存 MiB':'最高负载 %'} · 最近 120 次采样</p><svg viewBox="0 0 600 64" width="100%" height="90">${gpu.history.map((x,i)=>x[k]==null?'':`<rect x="${5*i}" width="4" y="${64-60*x[k]/(k==='used'?24576:100)}" height="${60*x[k]/(k==='used'?24576:100)}" fill="${k==='used'?'#2863f6':'#059784'}"><title>${time(x.t)}　${n(x[k])}</title></rect>`).join('')}</svg>`).join(''):''}</div>`
 }
}
})()
