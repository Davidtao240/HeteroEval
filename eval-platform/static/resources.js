/* Resource panels use saved observations. Only the binding dialog requests live inventory. */
const gpuReport = (() => {
  const root = document.getElementById("gpuReport");
  const esc = v => String(v ?? "—").replace(/[&<>"']/g, c => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
  const n = (x,u="") => Number.isFinite(x) ? x.toFixed(u==="%"?1:2)+u : "—";
  const time = x => x ? new Date(x*1000).toLocaleString("zh-CN",{timeZone:"Asia/Shanghai",hour12:false}) : "—";
  const metricName = {power:"功率",used:"显存",used_pct:"显存占比",temperature:"温度",util:"利用率"};
  const labels = {not_recorded:"无记录",ready:"采集完成",recording:"记录中",queued:"等待采集",
    collecting:"采集中",retry_wait:"等待重试",partial:"部分缺测",unavailable:"不可用",unbound:"未绑定固定设备",
    interrupted:"记录中断",complete:"完整",too_short:"执行不足 5 秒",no_successful_stream:"未打开成功响应流",
    missing_points:"监控缺测",no_samples:"无历史样本",monitor_unavailable:"监控不可达",source_changed:"采集源已变化",
    identity_conflict:"卡型不符",target_conflict:"采集目标冲突",clock_uncertain:"时钟不可信",no_improvement:"保留较完整版本",
    few_samples:"有效样本不足",incomplete_attempts:"有未完整响应的尝试",history_gap:"仅覆盖部分执行历史",
    overlap:"可能与其他任务共享",model_changed:"执行模型发生变化",unsealed:"执行段尚未关闭"};
  const status = s => labels[s] || esc(s);
  let controller, timer, pollUntil=0, pollingId;
  const path = id => "/api/eval/jobs/"+encodeURIComponent(id)+"/resources";
  async function request(url, method="GET", body, signal) {
    const r=await fetch(url,{cache:"no-store",method,
      signal:signal?AbortSignal.any([signal,AbortSignal.timeout(12000)]):AbortSignal.timeout(12000),
      ...(body?{headers:{"Content-Type":"application/json"},body:JSON.stringify(body)}:{})});
    if (!r.ok) {
      const detail=await r.json().catch(()=>({}));
      throw new Error(typeof detail.detail==="string"?detail.detail:"请求失败 · "+r.status);
    }
    return r.headers.get("content-type")?.includes("json")?r.json():r.text();
  }
  async function bind(ep) {
    const url="/api/endpoints/"+encodeURIComponent(ep.id)+"/resource-binding";
    const dialog=document.createElement("dialog");
    dialog.className="gpu-dialog";
    dialog.innerHTML=`<div class="dialog-head"><h2>硬件绑定 · ${esc(ep.name)}</h2><button class="btn btn-sm" type="button">关闭</button></div>
      <div class="dialog-body">读取绑定与设备清单…</div><div class="gpu-notice" role="status"></div>`;
    document.body.append(dialog);
    dialog.querySelector("button").onclick=()=>dialog.close();
    dialog.onclose=()=>dialog.remove();
    dialog.showModal();
    const body=dialog.querySelector(".dialog-body"), notice=dialog.querySelector(".gpu-notice");
    try {
      const [cfg,inv]=await Promise.all([request(url),request("/api/cluster/overview").catch(()=>null)]);
      const cards=(inv?.nodes||[]).flatMap(node=>node.cards.map(c=>({...c,node:node.node})));
      const previous=new Map((cfg.devices||[]).map(c=>[c.uuid,c]));
      body.innerHTML=`<p>${esc(ep.model_name)} · ${esc(ep.precision)} · ${cfg.enabled?"已确认 "+time(cfg.confirmed_at):cfg.validity==="endpoint_changed"?"端点已变化，请重新确认":"尚未绑定"}</p>
        <p class="muted">选择部署使用的物理卡。卡组代表观测范围，实际命中和独占情况仍需路由证据。</p>
        <form class="gpu-form"><label>路由模式<select name="route_mode"><option value="static">固定部署</option><option value="replicas">多副本</option><option value="dynamic">动态路由，仅记录时间</option></select></label>
        ${[["engine","推理引擎"],["strategy","并行策略"],["deployment_ref","部署版本"]].map(([key,label])=>
          `<label>${label}<input name="${key}" maxlength="64" value="${esc(cfg[key]||"")}"></label>`).join("")}</form>
        <div class="gpu-pick">${(inv?.nodes||[]).map(node=>`<details ${node.cards.some(c=>previous.has(c.uuid))?"open":""}><summary>${esc(node.node)} · ${node.cards.length} 张</summary>
          <button type="button" class="btn btn-sm gpu-all">全选 / 取消本节点</button>
          ${cards.map((c,i)=>c.node===node.node?`<div class="gpu-device"><label title="${esc(c.uuid)}"><input type="checkbox" value="${i}" ${previous.has(c.uuid)?"checked":""}> GPU ${c.index} · ${esc(c.model)} <small>…${esc(c.uuid.slice(-8))}</small></label>
          <input aria-label="副本编号" maxlength="64" value="${esc(previous.get(c.uuid)?.replica||"r1")}"></div>`:"").join("")}</details>`).join("")||"监控清单不可用，仍可解除绑定"}</div>
        <div class="actions"><button class="btn btn-primary" type="button" data-save>保存绑定</button>
        <button class="btn" type="button" data-off>解除绑定</button><span class="muted" data-count></span></div>`;
      const form=body.querySelector("form"), mode=form.elements.route_mode;
      form.onsubmit=e=>e.preventDefault();
      mode.value=cfg.route_mode||"static";
      function update(){
        const dynamic=mode.value==="dynamic";
        body.querySelector(".gpu-pick").hidden=dynamic;
        const count=body.querySelectorAll("input:checked").length;
        body.querySelector("[data-count]").textContent=dynamic?"不采集设备":"已选 "+count+" 张";
        body.querySelector("[data-save]").disabled=!dynamic&&!count;
      }
      body.onchange=update;
      body.querySelectorAll(".gpu-all").forEach(b=>b.onclick=()=>{
        const boxes=[...b.parentElement.querySelectorAll("input[type=checkbox]")];
        const on=boxes.some(x=>!x.checked);
        boxes.forEach(x=>x.checked=on);
        update();
      });
      update();
      if([...previous.keys()].some(uid=>!cards.some(c=>c.uuid===uid)))notice.textContent="原绑定设备未全部返回，请核对后再保存。";
      async function save(enabled) {
        const groups=new Map();
        if(enabled&&mode.value!=="dynamic") for(const box of body.querySelectorAll("input:checked")){
          const card=cards[box.value],replica=box.closest(".gpu-device").lastElementChild.value.trim()||"r1";
          const key=card.node+"/"+replica;
          if(!groups.has(key))groups.set(key,{node:card.node,replica,uuids:[]});
          groups.get(key).uuids.push(card.uuid);
        }
        notice.textContent="核对中…";
        try {
          await request(url,"PUT",{...Object.fromEntries(new FormData(form)),enabled,groups:[...groups.values()],
            revision:cfg.revision,endpoint_updated_at:cfg.endpoint_updated_at});
          body.textContent=enabled?"已保存。新任务和下次续跑将采用本次绑定。":"已解除，历史记录保持不变。";
          notice.textContent="";
        }catch(e){ notice.textContent=e.message; }
      }
      body.querySelector("[data-save]").onclick=()=>save(true);
      body.querySelector("[data-off]").onclick=()=>save(false);
    } catch(e){notice.textContent=e.message;}
  }
  function reset(){
    controller?.abort();
    clearTimeout(timer);
    root.replaceChildren();
    root.hidden=true;
    pollingId=null;
  }
  async function load(id,url){
    controller?.abort();
    clearTimeout(timer);
    controller=new AbortController();
    const signal=controller.signal;
    try{
      if(id)for(let attempt=0;attempt<2;attempt++){
        try{
          const data=await request(path(id),"GET",null,signal);
          if(data.job_id!==id)throw new Error("任务已切换");
          const energy=await request("/api/energy/jobs/eval/"+encodeURIComponent(id),"GET",null,signal).catch(()=>null);
          const revision=energy?.units?.length?"&energy_revision="+energy.energy_revision:"";
          const md=await request(url+"?resource_revision="+data.resource_revision+revision,"GET",null,signal);
          return {md,data,energy};
        }catch(e){
          if(signal.aborted)return {};
          if(!["resource_changed","energy_changed"].includes(e.message))break;
          if(attempt)throw new Error("资源报告已更新，请刷新");
        }
      }
      return {md:await request(url,"GET",null,signal),data:id?{failed:true}:null};
    }catch(e){ if(signal.aborted)return {}; throw e; }
  }
  const fields=[["power","平均总功率","power_avg_w","W"],["util","平均利用率","util_avg_pct","%"],
    ["used","峰值显存","used_peak_gib","GiB"],["used_pct","峰值显存占比","used_peak_pct","%"],
    ["temperature","最高温度","temp_max_c","℃"],["spread","最大负载差","util_spread_peak_pp","pp"]];
  function panel(g){
    return `<div class="gpu-block"><h3>${esc(g.node)} · ${g.devices.length} × ${esc(g.devices[0].model)} · ${esc(g.model)} · v${g.revision}</h3>
      <p class="muted">${g.sharing==="possible"?"可能共享":"共享情况未知"} · 实际命中未知${g.missing_segments?" · 下方分母仅含已采集段":""}</p>
      <div class="gpu-values">${fields.map(([k,label,col,unit])=>{
        const cv=g.coverage[k==="spread"?"util":k],val=g.summary[col];
        return `<div><small>${label}</small><strong class="${unit==="%"&&val>90?"gpu-high":""}">${n(val,unit)}</strong><small>${cv?cv.complete_buckets+"/"+cv.expected_buckets+" 周期":"无样本"}</small></div>`;
      }).join("")}</div>
      <details><summary>单卡明细与数据质量</summary><div class="gpu-table"><table><thead><tr><th>设备 / 副本</th><th>均功率</th><th>平均利用率</th><th>峰值显存</th><th>最高温</th></tr></thead>
      <tbody>${g.devices.map(d=>{
        const s=g.per_card[d.uuid]||{};
        return `<tr><td>GPU ${d.gpu_index} · ${esc(d.replica)}<br><small>${esc(d.uuid)}</small></td><td>${n(s.power_avg_w,"W")}</td><td>${n(s.util_avg_pct,"%")}</td><td>${n(s.used_peak_gib,"GiB")}</td><td>${n(s.temp_max_c,"℃")}</td></tr>`;
      }).join("")}</tbody></table></div>
      ${Object.entries(g.coverage).map(([key,v])=>`<p>${metricName[key]} · ${v.valid_points}/${v.expected_points} 卡点 · 最大缺口 ${v.max_gap_s}s ${esc(v.missing.join(", "))}</p>`).join("")}
      ${g.summary.hottest_uuid?`<p>最高温设备 · ${esc(g.summary.hottest_uuid)} · ${time(g.summary.hottest_at)}</p>`:""}</details></div>`;
  }
  function chart(el,data){
    if(!data.points.length){el.textContent="该指标无有效样本";return;}
    const canvas=document.createElement("canvas");
    canvas.width=1100;canvas.height=215;
    const ctx=canvas.getContext("2d"),points=data.points,max=Math.max(1,...points.map(p=>p.high));
    const start=points[0].start,end=points[points.length-1].end;
    const x=t=>45+1030*(t-start)/(end-start), y=v=>188-168*v/max;
    ctx.font="13px sans-serif";ctx.fillStyle="#465f80";
    for(let i=0;i<=4;i++){
      const v=max*i/4;
      ctx.fillText(v.toFixed(1),0,y(v)+4);
      ctx.fillStyle="#e2e8f0";ctx.fillRect(45,y(v),1030,1);ctx.fillStyle="#465f80";
    }
    ctx.fillText(time(start),45,210);ctx.fillText(time(end),905,210);
    let prev;
    for(const p of points){
      const px=x((p.start+p.end)/2);
      ctx.fillStyle="#2164f3";ctx.strokeStyle="#2164f3";ctx.lineWidth=2;
      if(prev&&!prev.gap&&!p.gap&&p.start===prev.end){
        ctx.beginPath();ctx.moveTo(x((prev.start+prev.end)/2),y(prev.mean));ctx.lineTo(px,y(p.mean));ctx.stroke();
      }
      ctx.fillRect(px-1,y(p.high),2,Math.max(2,y(p.low)-y(p.high)));
      prev=p;
    }
    const tip=document.createElement("p");
    canvas.onmousemove=e=>{
      const t=start+(end-start)*(e.offsetX/canvas.clientWidth*1100-45)/1030;
      const p=points.find(a=>a.start<=t&&t<a.end);
      tip.textContent=p?time(p.start)+" · 均值 "+n(p.mean,data.unit)+" · 峰值 "+n(p.high,data.unit)+" · "+p.count+" 点"+(p.gap?" · 缺测":""):"无样本";
    };
    el.replaceChildren(canvas,tip);
  }
  function show(data,jobs,refresh,current){
    root.hidden=!data||data.state==="not_recorded"&&!data.warnings.length;
    if(root.hidden)return;
    if(data.failed){root.textContent="硬件数据暂不可用";return;}
    const id=data.job_id;
    if(id!==pollingId){pollingId=id;pollUntil=Date.now()+120000;}
    const segments=data.segments;
    const curves=segments.flatMap((s,i)=>Object.keys(s.nodes).map(node=>({s,node,i})));
    root.innerHTML=`<div class="gpu-top"><h2>硬件资源分析</h2><span>${status(data.state)} · 执行窗口 ${n(data.active_seconds,"s")} · 跨度 ${n(data.elapsed_seconds,"s")}</span>
      <button class="btn btn-sm" data-refresh>刷新</button></div>
      <div class="gpu-note">部署范围观测 · 北京时间 · ${status(data.quality)} ${data.warnings.map(status).join(" · ")}</div>
      ${data.groups.map(panel).join("")}
      <details><summary>执行记录 · ${segments.length} 段</summary>${segments.map((s,i)=>`<p>第 ${i+1} 段 · ${time(s.start)} — ${time(s.end)} · ${status(s.state)} ${status(s.error||"")} · 尝试 ${s.counts.attempted||0} 次 · 完整响应 ${s.counts.completed||0} 次
        ${s.can_retry?`<button class="btn btn-sm" data-retry="${i}">重新采集</button>`:""}</p>
        ${(s.overlaps||[]).map(o=>`<p class="muted">${esc(o.job_id)} · ${esc(o.uuid)} · 重叠 ${s.end&&o.ended_at?n(Math.min(s.end,o.ended_at)-Math.max(s.start,o.started_at),"s"):"待确认"}</p>`).join("")}`).join("")}</details>
      ${curves.length?`<details><summary>任务期间 GPU 曲线</summary><div class="actions">
        <select aria-label="执行段" data-seg>${curves.map(({node,i},j)=>`<option value="${j}">第 ${i+1} 段 · ${esc(node)}</option>`).join("")}</select>
        <select aria-label="显卡" data-gpu></select><select aria-label="指标" data-metric>${["功率","利用率","已用显存","显存占比","温度","负载差"].map((name,i)=>`<option value="${fields[i][0]}">${name}</option>`).join("")}</select>
        <button class="btn btn-sm" data-draw>查看曲线</button></div><div data-chart></div></details>`:""}
      <details><summary>对比其他评估任务</summary><p class="muted">选择 1–3 个任务。按部署范围并列展示，不做排名。</p>
      <select aria-label="对比任务" multiple data-jobs>${jobs.filter(j=>j.job_id!==id&&j.resource_state).map(j=>`<option value="${esc(j.job_id)}">${esc(j.name)} · ${esc(j.job_id)}</option>`).join("")}</select>
      <button class="btn btn-sm" data-compare>对比</button><div data-results></div></details>
      <p role="status" data-error></p>`;
    const q=sel=>root.querySelector("[data-"+sel+"]");
    const guard=fn=>async()=>{
      try{await fn();}catch(e){if(current())q("error").textContent=e.message;}
    };
    q("refresh").onclick=guard(()=>{pollUntil=Date.now()+120000;return refresh();});
    if((data.warnings.includes("unsealed")||segments.some(s=>["recording","queued","collecting","retry_wait"].includes(s.state)))&&Date.now()<pollUntil)
      timer=setTimeout(guard(()=>current()&&refresh()),5000);
    root.querySelectorAll("[data-retry]").forEach(b=>b.onclick=guard(async()=>{
      await request(path(id)+"/retry","POST",{segment_id:segments[b.dataset.retry].segment_id});
      pollUntil=Date.now()+120000;
      if(current())await refresh();
    }));
    if(curves.length){
      q("seg").onchange=()=>{
        const {node,s}=curves[q("seg").value];
        q("gpu").innerHTML='<option value="">全部候选卡</option>'+s.snapshot.devices.filter(d=>d.node===node).map(d=>`<option value="${esc(d.uuid)}">GPU ${d.gpu_index} · ${esc(d.uuid.slice(-8))}</option>`).join("");
      };
      q("seg").onchange();
      const target=q("chart");
      let seq=0;
      for(const field of ["seg","gpu","metric"])q(field).addEventListener("change",()=>{seq++;target.replaceChildren();});
      q("draw").onclick=guard(async()=>{
        const {node,s}=curves[q("seg").value],token=++seq;
        if(q("metric").value==="spread")q("gpu").value="";
        const query=new URLSearchParams({segment_id:s.segment_id,node,metric:q("metric").value,uuid:q("gpu").value,resource_revision:data.resource_revision});
        const response=await request(path(id)+"/series?"+query,"GET",null,controller.signal);
        if(current()&&seq===token)chart(target,response);
      });
    }
    q("compare").onclick=guard(async()=>{
      const picked=[...q("jobs").selectedOptions].map(o=>o.value);
      if(!picked.length||picked.length>3)throw Error("请选择 1–3 个其他任务");
      const results=await Promise.all(picked.map(j=>request(path(j),"GET",null,controller.signal)));
      if(!current())return;
      q("results").innerHTML=[data,...results].map(r=>{
        const j=jobs.find(x=>x.job_id===r.job_id);
        return `<h3>${esc(j.name)} · ${status(r.quality)}</h3><small>${esc(j.dataset_name)} · ${esc(j.dataset_sha256?.slice(0,10))} · ${esc(JSON.stringify(j.sampling_params))} · ${esc(r.segments.map(s=>[s.snapshot.engine,s.snapshot.strategy,s.snapshot.algorithm].join(" ")).join(" / "))}</small>${r.groups.map(panel).join("")}`;
      }).join("");
    });
  }
  return {load,bind,reset,show,status};
})();
