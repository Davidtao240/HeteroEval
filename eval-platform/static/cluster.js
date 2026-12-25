(() => {
  const root = document.querySelector('#view-cluster');
  const el = id => document.getElementById('cm-' + id);
  const esc = x => String(x ?? '—').replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('"','&quot;');
  const fmt = (v, unit='', digits=1) => v == null ? '—' : Number(v).toFixed(digits) + unit;
  const gib = v => v == null ? '—' : fmt(v / 2**30);
  const time = (t, full=false) => !t ? '—' : new Date((t + 8*3600)*1000).toISOString()
    .slice(full ? 0 : 11, 19).replace('T',' ');
  const metrics = {util:'GPU 平均利用率', used:'已用显存', temperature:'最高温度', power:'GPU 总功耗',
                   cpu:'CPU 使用率',memory:'内存使用率',rx:'网络接收',tx:'网络发送'};
  const targets = {up:'正常', down:'离线', stale:'过期', unknown:'未知'};
  let data, selected, tab='overview', layout='grid', active=false, pending=false, failed='';
  let timer, trendTimer, request, chart;
  root.innerHTML = `
    <div class="page-head"><div><h1>集群监控</h1><p>Prometheus · 北京时间 · 每 5 秒刷新</p></div>
      <div class="cm-row"><span role="status" id="cm-status">等待采集</span>
        <button class="btn" id="cm-refresh">刷新</button></div></div>
    <div id="cm-alert" role="alert" hidden></div>
    <div id="cm-kpis"></div>
    <div class="cm-tools cm-row">
      <div class="cm-row"><button class="btn" id="cm-overview" aria-pressed="true">集群概览</button>
        <button class="btn" id="cm-history" aria-pressed="false">历史趋势</button></div>
      <div id="cm-filters" class="cm-row">
        <input type="search" placeholder="搜索节点或 IP" aria-label="搜索节点或 IP" id="cm-search">
        <select id="cm-model" aria-label="GPU 型号"><option value="">全部型号</option></select>
        <button class="btn" id="cm-layout">切换列表</button>
      </div>
    </div>
    <div id="cm-nodes"></div>
    <div id="cm-panel" class="cm-box" hidden></div>
    <dialog id="cm-drawer" aria-labelledby="cm-caption">
      <div class="dialog-head"><h2 id="cm-caption"></h2><button class="btn" id="cm-close">关闭</button></div>
      <div class="dialog-body"><div id="cm-details"></div><div id="cm-single"></div></div>
    </dialog>`;

  function options(select, items, all) {
    const html = `<option value="">${all}</option>` + [...new Set(items)].map(v=>`<option>${esc(v)}</option>`).join('');
    const previous = select.value;
    if (select.innerHTML !== html) {
      select.innerHTML = html;
      if (items.includes(previous)) select.value = previous;
    }
  }
  function vramPercent({used, free}) {
    return used != null && free != null && used + free > 0 ? used / (used + free) * 100 : null;
  }
  function bar(val) {
    const color = val > 90 ? 'var(--red)' : 'var(--blue)';
    return `<div class="cm-bar"><i style="width:${Math.min(100,val || 0)}%;background:${color}"></i></div>`;
  }
  function card(c, n) {
    const vram = vramPercent(c);
    return `<button class="cm-gpu" data-node="${esc(n)}" data-uuid="${esc(c.uuid)}">
      <span><strong>GPU ${c.index}</strong>${esc(c.model.replace('NVIDIA GeForce ',''))}</span>
      <div><span>利用率 <b>${fmt(c.util,'%',0)}</b></span>${bar(c.util)}</div>
      <div><span>已用显存 <b>${fmt(c.used,' GiB',2)} · ${fmt(vram,'%')}</b></span>${bar(vram)}</div>
      <span>可用 ${fmt(c.free,' GiB',2)}<b>${fmt(c.temperature,'°C',0)} · ${fmt(c.power,' W',0)}</b></span>
    </button>`;
  }
  let deployments, loadingModels=false, modelTimer, modelError=false;
  function hardware(cards) {
    const counts=new Map();
    for (const c of cards) counts.set(c.model,(counts.get(c.model)||0)+1);
    return [...counts].map(([name,count])=>count+' × '+esc(name)).join(' · ') || '暂无显卡数据';
  }
  function modelLine(node, detail=false) {
    const info=deployments?.nodes[node];
    const when=time(deployments?.timestamp);
    if (!info) return modelError?'查询失败':deployments?'未配置入口':'查询中…';
    if (info.status==='verified') {
      return `<strong>${info.models.map(esc).join(' · ')}</strong><small class="cm-good">${detail ? "接口已核验 · "+when : "已核验"}</small>`;
    }
    if (info.status==='empty') return '服务未列出模型 · '+when;
    if (!detail) return `<strong>${esc(info.record)}</strong><small>上次记录</small>`;
    const reason={auth:'需在异构算力端点配置有效 Key',unavailable:'服务入口不可达或异常',invalid:'模型列表格式异常'};
    return `<strong>${esc(info.record)}</strong><small class="cm-warn">上次部署记录 · 未核验</small>
      <small>${reason[info.status]} · ${when}</small>`;
  }
  async function refreshModels() {
    if (loadingModels || !active || document.hidden) return;
    loadingModels=true;
    try {
      deployments=await read('deployments');
      modelError=false;
    } catch {
      deployments=null;
      modelError=true;
    } finally { loadingModels=false; }
    if (tab==='overview') drawNodes();
    if (selected) details();
  }
  function nodeBox(n) {
    const h=n.host, cards=n.cards.filter(c=>!el('model').value || c.model===el('model').value);
    const util=cards.map(c=>c.util).filter(x=>x!=null);
    const spread=util.length>1 ? Math.max(...util)-Math.min(...util) : null;
    const free=cards.every(c=>c.free!=null) ? cards.reduce((s,c)=>s+c.free,0) : null;
    const watts=cards.length && cards.every(c=>c.power!=null) ? cards.reduce((s,c)=>s+c.power,0) : null;
    const states=Object.entries(n.targets).map(([job,t])=>
      `<span class="${t.state==='up'?'cm-good':'cm-warn'}">${job==='gpu-exporter'?'GPU':'系统'} ${targets[t.state]} · ${time(t.sample)}</span>`).join('');
    return `<article class="cm-box">
      <div class="cm-row cm-between"><div class="cm-row"><h2>${esc(n.node)}</h2>${esc(n.ip)}
        <strong>${n.cards.length} / ${n.expected || '—'} GPU</strong>
        ${n.complete?'':'<b class="cm-warn">采集不完整</b>'}</div><div class="cm-row">${states}</div></div>
      <div class="cm-identity">
        <div><span>显卡型号</span><strong>${hardware(n.cards)}</strong></div>
        <div><span>部署模型</span>${modelLine(n.node)}</div>
      </div>
      <div class="cm-host">
        <div>CPU · ${fmt(h.cores,' 核',0)}<b>${fmt(h.cpu,'%')}</b></div>
        <div>内存可用 / 总量 · ${fmt(h.memory,'%')} 已用<b>${gib(h.available)} / ${gib(h.total)} GiB</b></div>
        <div>根盘可用 / 总量<b>${gib(h.disk_free)} / ${gib(h.disk)} GiB</b></div>
        <div>网络 · eno* · 5 分钟<b>↓ ${fmt(h.rx,'',4)} ↑ ${fmt(h.tx,'',4)} MiB/s</b></div>
      </div>
      ${cards.length ? `<div class="cm-${layout}">${cards.map(c=>card(c,n.node)).join('')}</div>
      <footer>当前显示 ${cards.length} 张　·　利用率 0% 的卡 ${util.length ? util.filter(v=>v===0).length : '—'} 张　·　利用率极差 ${fmt(spread,' 个百分点',0)}　·　GPU 功耗 ${fmt(watts,' W')}　·　剩余显存 ${fmt(free,' GiB',2)}</footer>`
      : '<p>暂无可用的 GPU 指标</p>'}
    </article>`;
  }
  function drawNodes() {
    if (!data) return;
    const needle=el('search').value.trim().toLowerCase(), model=el('model').value;
    const nodes=data.nodes.filter(n=>(n.node+' '+n.ip).toLowerCase().includes(needle)
      && (!model || n.cards.some(c=>c.model===model)));
    const focus=document.activeElement;
    el('nodes').innerHTML=nodes.map(nodeBox).join('') || '<div class="cm-box">没有匹配的节点</div>';
    if (focus?.dataset.uuid) [...root.querySelectorAll('[data-uuid]')].find(b=>b.dataset.uuid===focus.dataset.uuid)?.focus({preventScroll:true});
  }
  function details() {
    const c=data.nodes.find(n=>n.node===selected.node)?.cards.find(c=>c.uuid===selected.uuid);
    el('caption').textContent=selected.node+' / GPU '+selected.index;
    el('details').innerHTML=(failed?'<p class="cm-warn">采集失败 · 以下为历史快照</p>':'')+
      (c ? `<h3>${esc(c.model)}</h3><p class="mono">${esc(c.uuid)}</p>
      <div class="cm-identity"><div><span>节点部署模型</span>${modelLine(selected.node, true)}</div></div><p class="muted">仅展示节点服务，未核实单卡与模型的对应关系。</p><p>驱动 ${esc(c.driver)}　·　利用率 ${fmt(c.util,'%')}　·　${fmt(c.temperature,'°C')}　·　${fmt(c.power,' W')}</p>
      <p>显存已用 ${fmt(c.used,' GiB',2)}（${fmt(vramPercent(c),'%')}）　·　可用 ${fmt(c.free,' GiB',2)}</p>` : '该设备当前不可观测');
  }
  function paint() {
    const partial=data?.status==='partial';
    el('alert').hidden=!failed && !partial;
    el('alert').textContent=failed ? failed+(data?'。以下为上次快照，非实时数据。':'。暂无可用快照。')
      : '部分采集异常，汇总仅覆盖有数据的设备。请检查节点状态和缺失项。';
    el('status').className=failed||partial?'cm-warn':'cm-good';
    el('status').textContent=(failed?'采集失败':partial?'部分异常':'采集正常')+' · '+time(data?.timestamp,true);
    if (!data) return;
    const s=data.summary;
    el('kpis').innerHTML=[
      ['在线节点',s.online+' / '+data.nodes.length],['可观测 GPU',s.count+' 张'],
      ['平均利用率',fmt(s.util,'%',1)],['已用显存 · '+fmt(vramPercent(s),'%'),fmt(s.used,' GiB',2)],
      ['GPU 总功耗',fmt(s.power,' W',1)],['最高温度',fmt(s.temperature,'°C',0)]
    ].map(([k,v])=>`<div class="cm-box">${k}<strong>${v}</strong></div>`).join('');
    options(el('model'),data.nodes.flatMap(n=>n.cards.map(c=>c.model)),'全部型号');
    if (tab==='overview') drawNodes();
    if (el('node')) options(el('node'),data.nodes.map(n=>n.node),'全部节点');
    if (selected) details();
  }
  async function read(url, signal) {
    const res=await fetch('/api/cluster/'+url,{signal:signal || AbortSignal.timeout(10000)});
    if (res.status===404) throw Error('监控接口未加载，请重启 HeteroEval 后端');
    if (!res.ok) throw Error(res.status===422?'请检查指标和时间范围':'Prometheus 查询失败，请检查监控服务和 SSH 转发');
    return res.json();
  }
  async function refresh() {
    if (pending || !active || document.hidden) return;
    pending=true;
    try {
      data=await read('overview');
      failed='';
    } catch (err) { failed=err.name==='TimeoutError'?'监控请求超时':err.message; }
    finally { pending=false; }
    paint();
  }
  function stopChart() {
    clearInterval(trendTimer);
    request?.abort();
    chart?.dispose();
    chart=null;
  }
  function openTrend() {
    const host=selected?el('single'):el('panel');
    const entries=Object.entries(metrics).slice(0,selected?4:8);
    host.innerHTML=`<div class="cm-row">
      <select id="cm-metric" aria-label="趋势指标">${entries.map(([k,v])=>`<option value="${k}">${selected?({util:'利用率',temperature:'温度',power:'功耗'}[k]||v):v}</option>`).join('')}<option value="energy">GPU 用电量 · Wh</option></select>
      ${selected?'':'<select id="cm-node" aria-label="历史节点"></select>'}
      <select id="cm-range" aria-label="时间范围"><option value="900">15 分钟</option><option value="3600" selected>1 小时</option>
      <option value="21600">6 小时</option><option value="86400">24 小时</option><option value="604800">7 天</option><option value="0">自定义</option></select>
      <div class="cm-row" id="cm-dates" hidden><input aria-label="开始时间" type="datetime-local" id="cm-start">
      <input aria-label="结束时间" type="datetime-local" id="cm-end"></div>
      <button class="btn" id="cm-load">查询</button></div>
      <p id="cm-note" role="status"></p><div id="cm-plot"></div>`;
    if (!selected) options(el('node'),data?.nodes.map(n=>n.node)||[],'全部节点');
    const now=Math.floor(Date.now()/1000);
    for (const [id,t] of [['start',now-3600],['end',now]]) el(id).value=time(t,true).slice(0,16).replace(' ','T');
    el('load').onclick=trend;
    host.onchange=()=>{el('dates').hidden=el('range').value!=='0';trend()};
    trend();
    trendTimer=setInterval(()=>{if(el('range').value!=='0') trend()},30000);
  }
  function offlinePlot(series, stamps, unit) {
    const colors=['#2563eb','#0d9488','#805ad5','#d97706'];
    const max=unit==='%' ? 100 : Math.max(0.001,...series.flatMap(s=>s.points.map(p=>p[1])));
    const width=Math.max(280,el('plot').clientWidth-20);
    const labels=series.map((s,i)=>`<b style="color:${colors[i%4]}">● ${esc(s.node)}</b>`).join('　');
    const lines=series.map((s,i)=>{
      let pen='M', d='';
      for(const [j,[,value]] of s.points.entries()) {
        if(value==null) {pen='M';continue;}
        const x=60+j*(width-70)/(stamps.length-1||1);
        d+=pen+x.toFixed(1)+' '+(222-200*value/max).toFixed(1)+' ';
        pen='L';
      }
      return `<path stroke="${colors[i%4]}" fill="none" stroke-width="2" d="${d}"/>`;
    });
    const ticks=[0,1,2,3,4].map(i=>`<path d="M60 ${222-i*50}H${width-10}" stroke="#e2e8f0"/>
      <text x="54" text-anchor="end" y="${226-i*50}">${+(max*i/4).toPrecision(4)}</text>`);
    return `<div>${labels}</div><svg role="img" aria-label="趋势图" viewBox="0 0 ${width} 260" width="100%" font-size="11" fill="#475569">
      ${ticks.join('')}${lines.join('')}<text x="4" y="248">${stamps[0]}</text>
      <text x="${width-6}" text-anchor="end" y="248">${stamps[stamps.length-1]}</text></svg>
      <details><summary>查看数据表（${unit}）</summary><table><thead><tr><th>时间</th>
      ${series.map(s=>'<th>'+esc(s.node)+'</th>').join('')}</tr></thead><tbody>
      ${stamps.map((t,i)=>'<tr><td>'+t+'</td>'+series.map(s=>'<td>'+fmt(s.points[i][1],unit,4)+'</td>').join('')+'</tr>').join('')}
      </tbody></table></details>`;
  }
  async function trend() {
    request?.abort();
    request=new AbortController();
    const signal=request.signal;
    const secs=Number(el('range').value);
    const end=secs?Math.floor(Date.now()/1000):Date.parse(el('end').value+'+08:00')/1000;
    const start=secs?end-secs:Date.parse(el('start').value+'+08:00')/1000;
    const metric=el('metric').value;
    const params=new URLSearchParams({metric,start,end});
    const node=selected?.node || el('node')?.value;
    if (node) params.set('node',node);
    if (selected) params.set('uuid',selected.uuid);
    const note=el('note'), plot=el('plot');
    note.textContent='查询中…';
    try {
      if (!(end>start && end-start<=604800)) throw Error('结束时间应晚于开始时间，最长 7 天');
      if(metric==='energy'){
        chart?.dispose();chart=null;
        return await energyUI.history(plot,note,node,selected?.uuid,start,end,signal);
      }
      plot.classList.remove('en');
      plot.style.height='';
      const {unit,series,step}=await read('history?'+params,signal);
      if (signal.aborted) return;
      if (!series.length) throw Error('所选时间段没有采样数据');
      note.textContent=`北京时间 · ${time(start,true)} 至 ${time(end,true)} · 间隔 ${step} 秒 · ${unit}`;
      const stamps=series[0].points.map(([t])=>time(t,true).slice(5));
      if (!window.echarts) {
        plot.innerHTML=offlinePlot(series,stamps,unit);
        return;
      }
      if (!chart) {plot.replaceChildren(); chart=window.echarts.init(plot);}
      chart.setOption({
        color:['#2563eb','#0d9488','#805ad5','#d97706'],legend:{top:4},
        tooltip:{trigger:'axis',renderMode:'richText',valueFormatter:v=>fmt(v,unit,4)},
        grid:{left:12,right:22,bottom:22,top:58,containLabel:true},
        xAxis:{type:'category',boundaryGap:false,data:stamps,axisLabel:{hideOverlap:true,formatter:v=>end-start<86400?v.slice(6):v.slice(0,11)}},
        yAxis:{type:'value',min:0,max:unit==='%'?100:undefined,name:unit},
        series:series.map(s=>({name:s.node,type:'line',showSymbol:false,data:s.points.map(p=>p[1])}))
      },true);
    } catch (err) {
      if (!signal.aborted) {note.textContent=err.message;chart?.clear();if(!chart) plot.replaceChildren();}
    }
  }
  function view(next) {
    stopChart();
    tab=next;
    for (const id of ['overview','history']) el(id).setAttribute('aria-pressed',id===tab);
    el('nodes').hidden=el('filters').hidden=tab==='history';
    el('panel').hidden=tab!=='history';
    if(tab==='history') openTrend(); else drawNodes();
  }
  el('nodes').onclick=e=>{
    const button=e.target.closest('[data-uuid]');
    if(!button) return;
    const {node,uuid}=button.dataset;
    selected={node,uuid,index:data.nodes.find(n=>n.node===node).cards.find(c=>c.uuid===uuid).index};
    details();
    el('drawer').showModal();
    openTrend();
  };
  el('close').onclick=()=>el('drawer').close();
  el('drawer').onclose=()=>{stopChart();selected=null;el('single').replaceChildren()};
  el('overview').onclick=()=>{view('overview');el('panel').replaceChildren()};
  el('history').onclick=()=>view('history');
  el('layout').onclick=()=>{
    layout=layout==='grid'?'list':'grid';
    el('layout').textContent=layout==='grid'?'切换列表':'切换卡片';
    drawNodes();
  };
  el('search').oninput=el('model').onchange=drawNodes;
  el('refresh').onclick=()=>{refresh();refreshModels();if(tab==='history')trend()};
  document.getElementById('refreshButton').addEventListener('click',()=>{if(active)el('refresh').click()});
  window.addEventListener('resize',()=>chart?.resize());
  function sync() {
    clearInterval(timer); clearInterval(modelTimer);
    if (!active || document.hidden) {stopChart();return;}
    refresh();
    timer=setInterval(refresh,5000); refreshModels(); modelTimer=setInterval(refreshModels,30000);
    if (selected || tab==='history') {
      trend();
      trendTimer=setInterval(()=>{if(el('range').value!=='0')trend()},30000);
    }
  }
  window.addEventListener('perf-view',e=>{
    active=e.detail==='cluster';
    queueMicrotask(sync);
  });
  document.addEventListener('visibilitychange',sync);
  if (location.hash==='#cluster') document.querySelector('[data-view="cluster"]').click();
})();
