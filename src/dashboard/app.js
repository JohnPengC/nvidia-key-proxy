'use strict';
const $ = id => document.getElementById(id);
const set = (id, value) => { $(id).textContent = value; };
const fmt = number => number.toLocaleString('zh-CN');
const clock = secs => new Date(secs*1000).toTimeString().slice(0,8);
let paused = false, busy = false, token = '', minutes = 5, historyData = [];
function svg(parent, tag, attrs, value) {
  const el = document.createElementNS('http://www.w3.org/2000/svg',tag);
  for (const [k,v] of Object.entries(attrs)) el.setAttribute(k,v);
  if (value !== undefined) el.textContent = value;
  parent.append(el);
  return el;
}
function graph() {
  const root = $('graph'), w = root.clientWidth, h = 181;
  if (!w) return;
  root.replaceChildren();
  root.setAttribute('viewBox','0 0 '+w+' '+h);
  const rows = historyData.slice(-(minutes*12+1));
  const end = rows.at(-1)?.[0] || Date.now()/1000;
  const start = end - minutes*60;
  const series = [1,2,3].map(j => rows.slice(1).map((r,i)=>Math.max(0,r[j]-rows[i][j])));
  const peak = Math.max(0,...series.flat());
  const top = Math.max(3,Math.ceil(peak/3)*3);
  const label = {fill:'#bad1c8','font-size':11};
  const left = Math.max(25,String(top).length*7+10);
  const x = t => left + (w-left-4)*(t-start)/(end-start);
  const y = v => h-28-v*(h-45)/top;
  for (let i=0;i<=3;i++) {
    const n = top*i/3;
    svg(root,'line',{x1:left,x2:w,y1:y(n),y2:y(n),stroke:'#386054','stroke-dasharray':'3 4'});
    svg(root,'text',{...label,x:left-9,y:y(n)+4,'text-anchor':'end'},n);
  }
  const steps = w<445 ? 3:5;
  for(let i=0;i<=steps;i++){
    const t=start+(end-start)*i/steps;
    svg(root,'text',{...label,x:x(t),y:h-4,'text-anchor':i===0?'start':i===steps?'end':'middle'},clock(t).slice(0,minutes===1?8:5));
  }
  const colors = ['#b9f579','#ffa997','#93cbfe'];
  series.forEach((values,j)=>{
    if (!values.length || (j && !values.some(Boolean))) return;
    const points = values.map((v,i)=>x(rows[i+1][0])+','+y(v));
    if(!j) svg(root,'polygon',{points:[x(rows[1][0])+','+y(0),...points,x(end)+','+y(0)].join(' '),fill:'#bbff7c','fill-opacity':.09});
    svg(root,'polyline',{points:points.join(' '),fill:'none',stroke:colors[j],'stroke-width':2,'stroke-linejoin':'round'});
    values.forEach((v,i)=>{
      if(v || i===values.length-1) {
        const dot=svg(root,'circle',{cx:x(rows[i+1][0]),cy:y(v),r:3,fill:colors[j]});
        svg(dot,'title',{},clock(rows[i+1][0])+' '+['请求','错误','切换'][j]+' '+v);
      }
    });
  });
  $('empty').hidden = peak>0;
  set('empty',rows.length<2?'等待下一次采样':'这段时间暂无流量');
}
function pool(keys){
  const states=['active','cooling','disabled','expired'];
  const total=states.reduce((n,k)=>n+keys[k],0);
  set('total',total);
  set('busy','在途 '+keys.in_flight);
  const ring=$('ring');
  ring.replaceChildren();
  const base={cx:60,cy:60,r:51,'stroke-width':12,fill:'none',pathLength:100};
  svg(ring,'circle',{...base,stroke:'#edf1ef'});
  let pos=0;
  states.forEach((k,i)=>{
    set(k,keys[k]);
    if(!keys[k])return;
    const pct=100*keys[k]/total;
    svg(ring,'circle',{...base,stroke:['#218464','#f0b150','#db7264','#b1bdb8'][i],transform:'rotate(-90 60 60)','stroke-dasharray':pct+' '+(100-pct),'stroke-dashoffset':-pos});
    pos+=pct;
  });
}
let selectedModel='', models={};
const reasonName={slow_disconnect:'长等待后断连',slow_model:'慢模型暂避',header_timeout:'响应头超时',degraded:'降级',retired:'退役',retired_cache:'退役缓存',circuit_open:'熔断',capacity:'容量不足',gateway_timeout:'上游超时',bad_gateway:'网关错误',upstream_error:'上游错误'};
function latencyChart(m, latency) {
  const root=$('trend');
  root.replaceChildren();
  const points=m.trend || [];
  const peak=Math.max(1,...points.flatMap(p=>[p.headers_ms||0,p.text_ms||0]));
  const minutes=points.length?Math.max(1,Math.ceil((m.tick-points[0].tick)/12)):10;
  const x=p=>390-(m.tick-p.tick)*340/(minutes*12);
  const y=v=>94-80*v/peak;
  for(const v of [0,peak/2,peak]){
    svg(root,'line',{x1:50,x2:390,y1:y(v),y2:y(v),stroke:'#dfe9e4'});
    svg(root,'text',{x:44,y:y(v)+4,'text-anchor':'end'},latency(v));
  }
  for(const [pos,label] of [[50,minutes+' 分钟前'],[220,minutes*30+' 秒前'],[390,'现在']]){
    svg(root,'text',{x:pos,y:114,'text-anchor':pos===50?'start':pos===390?'end':'middle'},label);
  }
  if(!points.length)svg(root,'text',{x:220,y:48,'text-anchor':'middle'},'暂无样本');
  for(const [field,color,label] of [['headers_ms','#168065','响应头'],['text_ms','#4269c8','正文']]){
    let prev;
    for(const p of points){
      if(p[field]==null)continue;
      if(prev && prev.tick+1===p.tick){
        svg(root,'line',{x1:x(prev),y1:y(prev[field]),x2:x(p),y2:y(p[field]),stroke:color,'stroke-width':2});
      }
      const dot=svg(root,'circle',{cx:x(p),cy:y(p[field]),r:3,fill:color});
      svg(dot,'title',{},(m.tick-p.tick)*5+' 秒前 · '+label+' '+latency(p[field]));
      prev=p;
    }
  }
  for(const p of points.filter(p=>p.failed)){
    const dot=svg(root,'circle',{cx:x(p),cy:94,r:3,fill:'#ce5041'});
    svg(dot,'title',{},(m.tick-p.tick)*5+' 秒前 · 未收到响应头 '+p.failed+' 次');
  }
}
function renderDetail(){
  const m=models[selectedModel];
  if(!m){$('detail').close();return;}
  set('detailTitle',selectedModel);
  const rate=m.attempts?(100*m.http_ok/m.attempts).toFixed(1)+'%':'—';
  set('modelSummary','上游尝试 '+fmt(m.attempts)+' 次 · HTTP 成功率 '+rate+' · 最近确认结束 '+(m.last_done?clock(m.last_done):'—'));
  const grid=$('distribution');
  grid.replaceChildren();
  const latency=ms=>ms==null?'—':ms>=1000?+(ms/1000).toFixed(2)+' s':ms+' ms';
  latencyChart(m,latency);
  const p=m.probe;
  const results={ok:'通过',busy:'并发已满',quota_wait:'额度不足',retired_cache:'已退役',no_available_keys:'暂无可用密钥',unexpected_text:'正文不符合预期',timeout:'超时',network_error:'连接失败',unconfirmed:'未确认结束',rate_limited:'限流'};
  const summary=p ? clock(p.at)+' · '+(results[p.result]||p.result)+' · 响应头 '+latency(p.headers_ms)+' · 正文 '+latency(p.first_text_ms)
      : m.probe_interval_seconds ? '等待首次采样' : '未开启';
  set('probeSummary','定时体检 · '+summary);
  const row=values=>values.forEach(value=>{
    const item=document.createElement('span');item.textContent=value;grid.append(item);
  });
  row(['延迟','样本','P50','P95']);
  for(const [name,key] of [['响应头','headers'],['首段正文','text'],['首个工具','tool'],['整段流','stream']]){
    const stats=m[key];
    row([name,fmt(stats.count),latency(stats.p50_ms),latency(stats.p95_ms)]);
  }
  set('streamSummary','流内错误 '+fmt(m.sse.upstream_error||0)+' · 结束未确认 '+fmt(m.sse.unconfirmed||0)+' · 中断 '+fmt(m.sse.interrupted||0));
  const reasons=Object.entries(m.switches).map(([reason,n])=>(reasonName[reason]||reason)+' '+fmt(n));
  set('reasons','切换原因 · '+(reasons.join(' / ')||'无切换'));
  const timeout=m.header_timeout_seconds;
  const configured=timeout==null?'继承路由设置':timeout?timeout+' 秒':'关闭';
  set('advice','响应头时限 · '+configured+(m.suggested_header_seconds?'。按 P95 加 20% 估算约 '+m.suggested_header_seconds+' 秒，请为备用模型预留总时限。':'。暂无足够数据给出建议。'));
}
$('closeDetail').onclick=()=>$('detail').close();
function modelButton(name){
  const button=document.createElement('button');
  button.className='inspect';
  button.textContent=name;
  button.setAttribute('aria-label','查看模型详情 '+name);
  button.onclick=()=>{selectedModel=name;renderDetail();$('detail').showModal();};
  return button;
}
function routes(items) {
  const rows=$('rows');
  const headers=[...document.querySelectorAll('th')].map(e=>e.textContent);
  rows.replaceChildren();
  $('noRoutes').hidden = !!items.length;
  set('routeCount','点击模型查看延迟 · '+items.length+' 个主模型 · '+items.filter(m=>m.fallbacks.length).length+' 条备用链');
  const alerts=[];
  for(const [name,health] of Object.entries(models)){
    if(health.slow_remaining_seconds) alerts.push(name+' · 慢模型暂避，'+health.slow_remaining_seconds+' 秒后可重试');
    if(!['retired','degraded'].includes(health.state))continue;
    const affected=items.filter(m=>m.model===name||m.fallbacks.includes(name)).flatMap(m=>m.aliases.length?m.aliases:[m.model]);
    alerts.push(name+(health.state==='retired'?' 已退役，缓存剩余 '+health.retired_seconds+' 秒':' 最近报告降级')+(affected.length?' · 相关路由 '+[...new Set(affected)].join('、'):''));
  }
  $('alerts').hidden=!alerts.length;
  set('alerts',alerts.join('\n'));
  for(const m of items){
    const health=models[m.model];
    const state=health?.slow_remaining_seconds?'暂避 '+health.slow_remaining_seconds+' 秒':({retired:'退役 '+m.retired_seconds+' 秒',degraded:'降级',responding:'有响应'})[health?.state]||'待观察';
    const tr=rows.insertRow();
    [m.aliases,m.model,m.fallbacks.join(' → ') || '未配置',m.limit||'不限',state].forEach((value,i)=>{
      const cell=tr.insertCell();
      cell.dataset.label=headers[i];
      const box=document.createElement('div');
      cell.append(box);
      if(i===1){box.append(modelButton(m.model));return;}
      if(i===2 && m.fallbacks.length){
        m.fallbacks.forEach((name,j)=>{if(j)box.append(' → ');box.append(modelButton(name));});
        return;
      }
      if(i || !value.length) {box.textContent=i?value:'直接调用';return;}
      for(const name of value){
        const badge=document.createElement('span');
        badge.className='tag';
        const windowSec=m.alias_timeouts?.[name];
        badge.textContent=name+(windowSec==null?'':windowSec?' · '+windowSec+'s':' · 关闭别名时限');
        box.append(badge);
      }
    });
  }
}
function status(text,ok){ set('status',text); $('status').className='pill '+(ok?'ok':'warn'); }
function notice(text){ $('notice').hidden=!text;set('notice',text||''); }
function render(data){
  const {stats:s,config:c}=data;
  status(data.ready?'服务就绪':'尚未就绪',data.ready);
  set('version','配置 v'+c.version+' · '+clock(c.changed)+' 生效');
  const reason={invalid:'配置校验失败',restart_required:'变更包含需要重启的字段',unreadable:'无法读取配置文件'}[c.status];
  notice([reason && (reason+'，继续使用 v'+c.version),s.dropped_logs && ('失败日志已丢弃 '+s.dropped_logs+' 条')].filter(Boolean).join(' · '));
  set('clock','更新于 '+clock(Date.now()/1000));
  set('requests',fmt(s.requests));
  set('retry','重试 '+fmt(s.retries)+' 次');
  set('rate',s.success+s.errors ? (100*s.success/(s.success+s.errors)).toFixed(1)+'%' : '—');
  set('errors','错误 '+fmt(s.errors)+' 次');
  set('latency',s.avg_seconds===null?'—':s.avg_seconds<1?(s.avg_seconds*1000).toFixed(1)+' ms':s.avg_seconds.toFixed(2)+' s');
  set('failovers',fmt(s.failovers));
  set('tokens',fmt(s.tokens)+' tokens');
  for(const key of ['completed','upstream_error','unconfirmed','interrupted']){
    set(key,fmt(s.sse[key]));
  }
  historyData=data.history;
  models=data.models;
  if($('detail').open)renderDetail();
  graph();pool(data.keys);routes(data.routes);
}
async function refresh(){
  if(busy)return;
  busy=true;
  try {
    const r=await fetch('/dashboard/api',{headers:token?{Authorization:'Bearer '+token}:{},cache:'no-store',signal:AbortSignal.timeout(8000)});
    if(r.status===401){
      $('auth').hidden=false;
      status('需要鉴权',false);
      notice(token?'令牌无效，请重新输入。':'');
      token='';
      return;
    }
    if(!r.ok)throw Error(r.status===404?'请从本机回环地址访问，或配置管理令牌。':'监控数据暂不可用');
    $('auth').hidden=true;
    render(await r.json());
  } catch(err) {status('连接中断',false);notice(err.message);}
  finally{busy=false;}
}
$('auth').onsubmit=e=>{e.preventDefault();token=$('token').value;$('token').value='';refresh();};
$('pause').onclick=()=>{paused=!paused;set('pause',paused?'恢复更新':'暂停更新');set('sampling',paused?'已暂停自动更新':'每 5 秒更新');if(!paused)refresh();};
$('refresh').onclick=refresh;
$('ranges').onclick=e=>{
  if(!e.target.dataset.min)return;
  minutes=Number(e.target.dataset.min);
  for(const b of $('ranges').children)b.setAttribute('aria-pressed',String(b===e.target));
  graph();
};
new ResizeObserver(graph).observe($('plot'));
setInterval(()=>{if(!paused && !document.hidden && $('auth').hidden)refresh();},5000);
refresh();
