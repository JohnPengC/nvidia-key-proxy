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
        svg(dot,'title',{},clock(rows[i+1][0])+' '+['请求','错误','重试'][j]+' '+v);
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
  set('modelSummary','上游尝试 '+fmt(m.attempts)+' 次 · 无响应头 '+fmt(m.attempts-m.headers.count)+' 次 · HTTP 成功率 '+rate+' · 最近确认结束 '+(m.last_done?clock(m.last_done):'—'));
  const grid=$('distribution');
  grid.replaceChildren();
  const latency=ms=>ms==null?'—':ms>=1000?+(ms/1000).toFixed(2)+' s':ms+' ms';
  latencyChart(m,latency);
  const row=values=>values.forEach(value=>{
    const item=document.createElement('span');item.textContent=value;grid.append(item);
  });
  row(['延迟','样本','P50','P95']);
  for(const [name,key] of [['响应头','headers'],['首段正文','text'],['首个工具','tool'],['整段流','stream']]){
    const stats=m[key];
    row([name,fmt(stats.count),latency(stats.p50_ms),latency(stats.p95_ms)]);
  }
  set('streamSummary','流内错误 '+fmt(m.sse.upstream_error||0)+' · 结束未确认 '+fmt(m.sse.unconfirmed||0)+' · 中断 '+fmt(m.sse.interrupted||0));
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
function table(id,rows){
  const target=$(id);
  const titles=[...target.closest('table').querySelectorAll('th')];
  target.replaceChildren();
  $(id+'Empty').hidden=rows.length>0;
  for(const row of rows){
    const tr=target.insertRow();
    row.forEach((value,index)=>{
      const td=tr.insertCell();
      td.dataset.label=titles[index].textContent;
      td.append(value);
    });
  }
}
function records(data){
  const stages={selecting:'选择密钥',headers:'等待响应头',first_content:'等待首段内容',streaming:'传输中',backoff:'等待重试'};
  const states={active:'可用',disabled:'禁用',cooling:'冷却',expired:'过期'};
  table('recent',data.errors.map(e=>[clock(e.at),e.status,e.model]));
  table('pending',data.ongoing.map(r=>[r.model,r.key||'—',stages[r.stage]||r.stage,(r.elapsed_ms/1000).toFixed(1)+' s']));
  table('credentials',data.pool.map(k=>[k.key,states[k.state],fmt(k.attempts),fmt(k.rate_limited),fmt(k.in_flight),k.ready_in_secs==null?'—':k.ready_in_secs+' s']));
  const ms=v=>v==null?'—':fmt(v)+' ms';
  table('observed',Object.entries(data.models).filter(([,m])=>m.attempts)
    .map(([name,m])=>[modelButton(name),fmt(m.attempts),fmt(m.http_ok),fmt(m.attempts-m.headers.count),ms(m.headers.p50_ms),ms(m.text.p50_ms)]));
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
  set('concurrency',fmt(data.keys.in_flight));
  set('firstText','平均首段正文 '+(s.first_text_seconds==null?'—':s.first_text_seconds.toFixed(2)+' s'));
  set('inputTokens',fmt(s.input_tokens));
  set('outputTokens',fmt(s.output_tokens));
  set('tokens',fmt(s.tokens));
  const count=(...names)=>fmt(names.reduce((sum,name)=>sum+(s.events[name]||0),0));
  set('limited',count('rate_limited'));
  set('authCooldown',count('auth_cooldown'));
  set('waitFailed',count('token_wait_failed'));
  set('startTimeout',count('model_timeout')+' / '+count('first_content_timeout'));
  set('idleTimeout',count('idle_timeout'));
  set('requestTimeout',count('request_timeout'));
  set('transport',count('connect','timeout','eof','body_read','read_error')+' / '+count('cancelled'));
  set('invalidReply',count('empty_choices')+' / '+count('stream_start'));
  set('reloadCounts',count('applied')+' / '+count('invalid','restart_required','unreadable'));
  for(const key of ['completed','upstream_error','unconfirmed','interrupted']){
    set(key,fmt(s.sse[key]));
  }
  historyData=data.history;
  models=data.models;
  if($('detail').open)renderDetail();
  graph();pool(data.keys);records(data);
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
