// Run against an isolated local service using HETEROEVAL_DB_PATH=data/ui-test.db.
const {chromium}=require('playwright')
const assert=require('node:assert/strict')
const base='http://127.0.0.1:8098'
const sample=require('../docs/energy-center.example.json')
const delay=ms=>new Promise(resolve=>setTimeout(resolve,ms))

async function verify(browser){
 const page=await browser.newPage({viewport:{width:1366,height:860}})
 page.setDefaultTimeout(5000)
 const errors=[]
 page.on('pageerror',e=>errors.push(e.message))
 const click=selector=>page.locator(selector).click()
 const tab=name=>click('.en-tabs [data-tab="'+name+'"]')
 const see=(selector,text)=>page.locator(selector).filter({hasText:text}).first().waitFor()
 async function screenshot(name){
  await page.evaluate(()=>window.scrollTo({top:0,behavior:'instant'}))
  await page.screenshot({path:'output/playwright/'+name+'.png',fullPage:true})
 }
 await page.route('https://**/*',route=>route.abort())
 const health=await (await page.request.get(base+'/api/health')).json()
 assert.equal(health.status,'ok')
 assert.equal(require('node:path').basename(health.db),'ui-test.db')
 {
  // Simulate missing APIs without disconnecting Prometheus or modifying the service.
  await page.route('**/api/energy/overview/**',r=>r.fulfill({status:404,json:{}}))
  await page.route('**/api/energy/capabilities?refresh=true',r=>r.fulfill({status:503,json:sample.error}))
  await page.route('**/api/energy/jobs',r=>r.fulfill({json:[]}))
 }
 await page.goto(base+'/#energy')
 await see('#enStat0','总览接口尚未提供')
 await tab('jobs')
 await see('#enBody','暂无任务')
 await tab('manage')
 await click('#enProbe')
 await see('#enSensors','SSH')
 assert.equal(await page.isEnabled('#enProbe'),true)
 console.log('Isolated health, missing overview, empty jobs and probe failure passed')
 let mode='',probe='success',advanced=true,enabled=true
 const history=[]
 const ratio={tokens_per_s:25,j_per_token:2,tokens_per_j:0.5,kwh_per_million:0.556}
 const units=['one','two'].map(unit_id=>({
  unit_id,sharing:'exclusive',evidence:{valid:true},description:unit_id==='one'?'档位 1 · 并发 2':'档位 2 · 并发 4',state:'published',window:{a_ms:sample.request.from_ms,b_ms:sample.request.to_ms},
  snapshot:{model:'Demo',devices:[{uuid:'GPU-demo',model:'Demo GPU',node:'demo-a',gpu_index:0}]},
  requests:{output_tokens:180000},scope:'exclusive',blocked_by:[],unit_ratio:ratio,active_revision:1,
  measurement:{cards:[{uuid:'GPU-demo',covered_ms:3600000,common_j:360000}],energy_wh:100,observed_energy_j:360000,coverage_all:1,power_avg_w:100,quality:'valid'},replay_available:true
 }))
 await page.route('**/api/energy/**',async route=>{
  const req=route.request(),url=new URL(req.url()),path=url.pathname.slice('/api/energy/'.length),q=url.searchParams
  const send=(json,status=200)=>route.fulfill({json,status})
  if(path==='capabilities'&&q.has('refresh')){
   if(probe==='slow')await delay(31000)
   if(probe==='error')return send(sample.error,503)
   return send({enabled,advanced,eval:true,perf:true,source:'demo',step_s:5,checked_at:sample.live.as_of_ms,cards:probe==='empty'?[]:[{node:'demo-a',gpu_index:0,model:'Demo GPU',counter:true,power:true,scrape_s:5,resolution_s:30,minimum_s:90}]})
  }
  if(path==='capabilities')return send({enabled,advanced,eval:true,perf:true,source:'demo',step_s:5})
  if(path==='jobs')return send([{kind:'eval',jid:'demo',units:2,latest:sample.request.to_ms}])
  if(path==='jobs/eval/demo')return send({units,decisions:[],summary:{},energy_revision:'v1'})
  if(path.endsWith('/series'))return send({curves:{power_w:[[sample.request.to_ms,100]],cumulative_wh:[[sample.request.to_ms,100]]}})
  if(path.endsWith('/evidence'))return send({valid:true,deployment:'demo',events:[]})
  if(path==='tariffs')return send([{name:'lab',version:1,price:'0.80000000',currency:'CNY',from_ms:sample.request.from_ms,to_ms:sample.request.to_ms}])
  if(path==='cost/preview')return send({cost:{amount:'0.08',currency:'CNY'}})
  if(path==='compare'){
   const body=req.postDataJSON()
   assert.equal(body.units[0].unit_id,'two')
   const blocked=mode==='blocked'
   return send({comparable:!blocked,uncertain:mode==='near',winner:blocked?null:0,
    differences:blocked?['shared_load']:[],
    observations:body.units.map((u,i)=>({...u,ratio:i?{tokens_per_s:20,j_per_token:2.5,tokens_per_j:.4,kwh_per_million:.694}:ratio,
     reasons:blocked?['usage_missing']:[],saving:i?-.25:0}))})
  }
  const node=q.get('node')
  if(path==='overview/live'){
   if(mode==='offline')return send(sample.error,503)
   const live={...sample.live,node}
   if(node)Object.assign(live,{observed_cards:1,expected_cards:1,power_w:100})
   if(mode==='midnight')live.as_of_ms=Date.parse('2027-01-01T00:00:00+08:00')
   return send(live)
  }
  if(path!=='overview/history')return route.continue()
  history.push(url.search)
  const range=q.get('range'),from_ms=+q.get('from_ms'),to_ms=+q.get('to_ms')
  const data={...sample.history,node,range,from_ms,to_ms}
  if(mode==='offline')return send(sample.error,503)
  if(range==='month'||range==='today'){
   Object.assign(data,{points:[],by_node:[],by_model:[],covered_ms:to_ms-from_ms,energy_kwh:(node?100:300)*(to_ms-from_ms)/3600000000})
   if(range==='month')Object.assign(data,{cost_reason:null,cost:{currency:'CNY',amount:(data.energy_kwh*.8).toFixed(2),price:'0.80000000',tariff_ref:'lab',version:1}})
   return send(data)
  }
  if(mode==='waiting')return send(sample.pending,202)
  if(mode==='pending'){mode='';return send(sample.pending,202)}
  if(typeof mode==='number')return send(sample.error,mode)
  if(node)Object.assign(data,{avg_power_w:100,energy_kwh:.1,expected_cards:1,by_node:[{...data.by_node[1],share:1}],by_model:[{...data.by_model[0],cards:1,energy_kwh:.1}],points:data.points.map(p=>({...p,avg_power_w:100,energy_kwh:p.energy_kwh/3,cumulative_kwh:p.cumulative_kwh/3}))})
  if(mode==='partial'){
   data.quality='partial'
   data.coverage=.99994
   data.reasons=['sampling_gap']
   data.points[3]={...data.points[3],coverage:0,avg_power_w:null,cumulative_kwh:null,energy_kwh:null}
  }
  if(mode==='zero')Object.assign(data,{energy_kwh:0,avg_power_w:0,by_node:[],by_model:[],points:[]})
  return send(data)
 })
 await tab('overview')
 await see('#enTrend','300.00 W')
 mode='pending'
 await click('[data-range="1h"]')
 await see('#enTrend','正在统计')
 await see('#enTrend','0.300 kWh')
 assert.equal(history.at(-1),history.at(-2))
 assert.equal(history.length,5)
 assert.deepEqual(Object.fromEntries(new URLSearchParams(history.at(-1))),{range:'1h',from_ms:String(sample.request.from_ms),to_ms:String(sample.request.to_ms)})
 await see('#enGroups','66.7%')
 await see('#enGroups','0.100 kWh')
 await screenshot('overview')
 await page.setViewportSize({width:390,height:844})
 await screenshot('mobile')
 const checkWidth=async()=>assert.ok(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth))
 await checkWidth()
 await click('[data-node="demo-a"]')
 await see('#enTrend','0.100 kWh')
 await see('#enStat0','100.00')
 await page.selectOption('#enNode','')
 await see('#enTrend','0.300 kWh')
 for(const [code,message] of [[429,'队列已满'],[403,'本机'],[422,'参数无效'],[503,'SSH']]){
  mode=code
  await click('.page-head [data-refresh]')
  await see('#enTrend',message)
  await see('#enStat0','300.00')
 }
 mode=''
 await click('#enTrend [data-refresh]')
 await see('#enTrend','0.300 kWh')
 mode='waiting'
 await click('[data-range="24h"]')
 await see('#enTrend','正在统计')
 const count=history.length
 mode=''
 await click('[data-range="1h"]')
 await see('#enTrend','0.300 kWh')
 await delay(2200)
 assert.equal(history.length,count+1)
 mode='waiting'
 await click('[data-range="24h"]')
 await see('#enTrend','正在统计')
 await click('.nav [data-view="jobs"]')
 const exited=history.length
 await delay(2200)
 assert.equal(history.length,exited)
 mode=''
 await click('.nav [data-view="energy"]')
 await see('#enTrend','0.300 kWh')
 mode='partial'
 await click('[data-range="7d"]')
 await see('#enTrend','采样断档')
 await see('#enTrend','不足 100%')
 assert.equal(await page.locator('#enGroups progress').count(),0)
 assert.equal((await page.locator('#enTrend path').first().getAttribute('d')).split('M').length,3)
 mode='zero'
 await click('[data-range="30d"]')
 await see('#enTrend','0.000 kWh')
 mode='offline'
 await click('.page-head [data-refresh]')
 await see('#enStat0','SSH')
 await see('#enTrend','SSH')
 mode='midnight'
 await click('.page-head [data-refresh]')
 await see('#enStat1','等待首个样本')
 await see('#enStat2','等待首个样本')
 advanced=false
 mode=''
 await click('.page-head [data-refresh]')
 await see('#enStat2','高级功能未开启')
 assert.ok(await page.isDisabled('[data-range="7d"]'))
 enabled=false
 await click('.page-head [data-refresh]')
 await see('#enBody','采集未开启')
 enabled=advanced=true
 console.log('Overview, filters, HTTP recovery, gaps, midnight and switches passed')
 await tab('jobs')
 await page.selectOption('[data-window]','1')
 assert.ok(await page.isHidden('[data-index="0"]'))
 await page.selectOption('[data-window]','')
 for(const row of [0,1]){
  const sel='[data-index="'+row+'"] '
  await click(sel+'summary')
  await click(sel+'[data-op="plot"]')
  await see(sel+'[data-detail]','累计电量')
  await click(sel+'[data-op="proof"]')
  await see(sel+'[data-detail]','证据有效')
  await click(sel+'[data-op="cost"]')
  await page.selectOption(sel+'[data-rate]','0')
  await see(sel+'[data-detail]','0.080000')
  await click(sel+'[data-op="add"]')
 }
 await checkWidth()
 await page.setViewportSize({width:1366,height:860})
 await page.selectOption('[data-window]','1')
 await click('[data-index="1"] [data-op="plot"]')
 await see('[data-index="1"] [data-detail]','累计电量')
 await screenshot('windows')
 await page.setViewportSize({width:390,height:844})
 await tab('compare')
 await click('[data-base="1"]')
 await click('#enCompare')
 await see('#enComparison','最低')
 await checkWidth()
 await page.setViewportSize({width:1366,height:860})
 await screenshot('comparison')
 mode='near'
 await click('#enCompare')
 await see('#enComparison','差异不足')
 mode='blocked'
 await click('#enCompare')
 await see('#enComparison','同卡窗口重叠')
 await see('#enComparison','缺少真实用量')
 assert.ok(!(await page.innerText('#enComparison')).includes('最低'))
 await page.setViewportSize({width:390,height:844})
 await tab('manage')
 await click('#enProbe')
 await see('#enSensors','Demo GPU')
 await checkWidth()
 await page.setViewportSize({width:1366,height:860})
 await screenshot('management')
 for(const [state,message] of [['empty','未发现设备'],['error','SSH'],['slow','请求超时'],['success','Demo GPU']]){
  probe=state
  await click('#enProbe')
  await page.locator('#enSensors').filter({hasText:message}).waitFor({timeout:33000})
  assert.ok(await page.isEnabled('#enProbe'))
 }
 assert.deepEqual(errors,[])
 console.log('Task curves, comparison, mobile, probe success, empty, failure, timeout and recovery passed')
}
async function main(){
 const browser=await chromium.launch({channel:'chrome',headless:true})
 try{await verify(browser)}finally{await browser.close()}
}
main().catch(error=>{console.error(error);process.exitCode=1})
