"use strict";
const $ = (id) => document.getElementById(id);
const escapeHTML = (value) => String(value ?? "").replace(/[&<>"']/g, c => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
let mode = "demo", token = "", events = [], stats = {}, demoEvents = [], activeID = null, refreshing = false;
let pages = [""], nextCursor = "", queryVersion = 0, searchTimer;
let sampleResult = null;
let attemptReport = null;
const labels = {pending:"Pending",delivering:"Delivering",retrying:"Retrying",dead:"Failed",delivered:"Delivered",retryable:"Retryable",failed:"Failed",interrupted:"Interrupted"};
const status = state => `<span class="status ${escapeHTML(state)}">${escapeHTML(labels[state] || state)}</span>`;
const ago = value => {
  if (!value) return "—";
  const minutes = Math.max(0, Math.floor((Date.now()-new Date(value).getTime())/60000));
  if (!minutes) return "Just now";
  if (minutes < 60) return `${minutes}m ago`;
  if (minutes < 1440) return `${Math.floor(minutes/60)}h ago`;
  return new Date(value).toLocaleDateString();
};
const notify = text => { $("notice").textContent = text; };
const simNotice = "Interactive browser simulation · Events and failures are generated locally. Connect the Go server with MariaDB to exercise real persistence and HTTP delivery.";
function seedDemo(){
  const rows = [
    ["payment.succeeded","stripe","delivered",1,2],["pull_request.closed","github","delivered",1,4],
    ["order.created","store","retrying",2,7],["payment.succeeded","stripe","dead",5,12],
    ["pull_request.closed","github","delivered",3,18],["order.created","store","delivered",1,27],
    ["payment.succeeded","stripe","delivered",2,32],["pull_request.closed","github","delivered",1,52],
    ["order.created","store","delivered",1,59],["payment.succeeded","stripe","delivered",1,75],
    ["order.created","store","dead",5,82],["pull_request.closed","github","delivered",1,99]
  ];
  demoEvents = rows.map(([kind,source,state,count,mins],i)=>{
    const created = new Date(Date.now()-mins*60000).toISOString();
    const event = {id:1000+rows.length-i,event_id:`evt_${(1000+rows.length-i).toString(16)}`,kind,source,destination:"demo",status:state,attempts:count,limit:5,created,updated:created,payload:JSON.stringify({type:kind,reference:`sample-${i+1}`},null,2),failures:state==="dead"?5:count-1,history:[]};
    for(let n=1;n<=count;n++){const success=state==="delivered"&&n===count;event.history.unshift({number:n,status:success?"delivered":"retryable",http_code:success?204:503,error:success?"":"Simulated destination unavailable",duration_ms:40+n*11,dns_ms:4,tcp_ms:6,tls_ms:12,started:created,ended:created});}
    if(state==="retrying"){event.next=Date.now()+5000;event.failures=2;}
    return event;
  });
}
function simulateTick(){
  let changed=false;
  for (const e of demoEvents){
    if(["pending","retrying"].includes(e.status)&&e.next<=Date.now()){
      e.attempts++;
      const ok=e.attempts>e.failures;
      e.status=ok?"delivered":e.attempts>=e.limit?"dead":"retrying";
      e.updated=new Date().toISOString();
      e.next=Date.now()+Math.min(1000*2**e.attempts,6000);
      e.history.unshift({number:e.attempts,status:ok?"delivered":"retryable",http_code:ok?204:503,error:ok?"":"Simulated receiver unavailable",dns_ms:4,tcp_ms:6,tls_ms:12,duration_ms:43+e.attempts*8,started:e.updated,ended:e.updated});
      changed=true;
    }
  }
  return changed;
}
async function request(path,options={}){
  const response=await fetch(path,{...options,headers:{"Content-Type":"application/json","Authorization":"Bearer "+token,...options.headers},cache:"no-store"});
  const data=await response.json();
  if(!response.ok) throw Error(data.error||"Request failed");
  return {data, headers: response.headers};
}
async function api(path, options){ return (await request(path, options)).data; }
function setMode(next){
  mode=next;
  pages=[""];nextCursor="";queryVersion++;
  $("mode").textContent={live:"Live server",sample:"Live sample",demo:"Browser simulation"}[mode];
  $("connection").textContent=mode==="demo"?"Simulation active":"Server connected";
  $("connection-dot").classList.toggle("connected",mode!=="demo");
  $("connect").textContent=mode==="live"?"Connection settings":"Connect local server";
  $("sample").textContent=mode==="sample"?"Use browser simulation":"View real sample event";
  $("new-event").hidden=mode==="sample";
  $("queue-health").hidden=true;
  notify({live:"Live Go server with MariaDB · Events are persisted and delivered by workers.",sample:"Read-only sample from MariaDB. A real Go worker delivered this event to a controlled HTTP receiver.",demo:simNotice}[mode]);
}
async function refresh(){
  if(refreshing)return;
  refreshing=true;
  const version = queryVersion;
  try{
    if(mode==="live"){
      const params = new URLSearchParams({limit:"25", before:pages.at(-1), status:$("filter").value, q:$("search").value});
      const [page, snapshot] = await Promise.all([request("/api/events?"+params),api("/api/stats?include=queue")]);
      if(version!==queryVersion)return;
      events=page.data;stats=snapshot.counts??snapshot;nextCursor=page.headers.get("X-Next-Cursor")||"";
      $("queue-health").hidden=!snapshot.queue;
      if(snapshot.queue){
        $("queue-ready").textContent=snapshot.queue.ready;
        $("queue-age").textContent=snapshot.queue.ready?`${snapshot.queue.oldest_ready_seconds} s`:"—";
        $("queue-expired").textContent=snapshot.queue.expired_leases;
      }
    }
    else if(mode==="sample"){
      const result = await api("/api/sample");
      if(version!==queryVersion)return;
      sampleResult=result;
      events=[result.event];stats={[result.event.status]:1};
    } else {
      simulateTick();
      events=demoEvents;
      stats={pending:0,delivering:0,retrying:0,delivered:0,dead:0};
      events.forEach(e=>stats[e.status]++);
    }
    render();
    if(activeID!==null&&$("detail").open)await detail(activeID,false);
  }catch(error){notify("Server request failed: "+error.message);}
  finally{refreshing=false;if(version!==queryVersion)refresh();}
}
function render(){
  const total = Object.values(stats).reduce((sum,n)=>sum+n,0);
  const inflight=(stats.pending||0)+(stats.delivering||0)+(stats.retrying||0);
  const delivered=stats.delivered||0,dead=stats.dead||0,terminal=delivered+dead;
  $("total").textContent=total;$("delivered").textContent=delivered;
  $("pending").textContent=inflight;$("dead").textContent=dead;
  $("rate").textContent=terminal?(delivered/terminal*100).toFixed(0)+"%":"—";
  $("distribution-label").textContent=total?`${total} events tracked`:"Waiting for events";
  [["bar-good",delivered],["bar-pending",inflight],["bar-dead",dead]].forEach(([id,n])=>$(id).style.width=total?(n/total*100)+"%":"0");
  const q=$("search").value.toLowerCase(),filter=$("filter").value;
  const filtered=mode==="live"?events:events.filter(e=>(!filter||e.status===filter)&&`${e.event_id} ${e.kind} ${e.source}`.toLowerCase().includes(q));
  $("page-number").textContent={live:"Page "+pages.length,sample:"Stored sample",demo:"Browser fixtures"}[mode];
  $("previous-page").hidden=$("next-page").hidden=mode!=="live";
  $("previous-page").disabled=pages.length===1;
  $("next-page").disabled=!nextCursor;
  $("record-count").textContent=`${filtered.length} records`;
  $("events").innerHTML=filtered.length?filtered.map(e=>`<tr><td><span class="event-name">${escapeHTML(e.kind)}</span><span class="event-id">${escapeHTML(e.source)} · ${escapeHTML(e.event_id)}</span></td><td>${status(e.status)}</td><td>${escapeHTML(e.destination)}</td><td>${escapeHTML(e.attempts)} / ${escapeHTML(e.limit)}</td><td>${escapeHTML(ago(e.updated))}</td><td><button class="inspect" data-id="${escapeHTML(e.id)}">Inspect →</button></td></tr>`).join(""):'<tr><td colspan="6" class="empty">No matching events.</td></tr>';
}
async function detail(id,show=true){
  let e,attempts;
  try{
    if(mode==="live"){const result=await api("/api/events/"+id);e=result.event;attempts=result.attempts;}
    else if(mode==="sample"){if(sampleResult?.event.id!==id)return;({event:e,attempts}=sampleResult);}
    else{e=demoEvents.find(x=>x.id===id);if(!e)return;attempts=e.history;}
    activeID=id;
    attemptReport = {event:e, attempts, mode};
    $("detail-body").innerHTML=`<div class="attempt-head"><h2>${escapeHTML(e.kind)}</h2>${status(e.status)}</div><div class="detail-grid"><div><small>Event ID</small><strong>${escapeHTML(e.event_id)}</strong></div><div><small>Source → destination</small><strong>${escapeHTML(e.source)} → ${escapeHTML(e.destination)}</strong></div><div><small>Attempts</small><strong>${escapeHTML(e.attempts)} / ${escapeHTML(e.limit)}</strong></div><div><small>Created</small><strong>${escapeHTML(new Date(e.created).toLocaleString())}</strong></div></div>
    <h2 class="detail-sub">Payload</h2><pre class="payload">${escapeHTML(e.payload)}</pre><h2 class="detail-sub">Delivery history</h2>
    ${attempts.map(a=>`<div class="attempt"><div class="attempt-head"><strong>Attempt ${escapeHTML(a.number)} · ${a.http_code?escapeHTML(a.http_code):"No response"}</strong>${status(a.status)}</div><div class="timings"><span>DNS ${escapeHTML(a.dns_ms)} ms</span><span>TCP ${escapeHTML(a.tcp_ms)} ms</span><span>TLS ${escapeHTML(a.tls_ms)} ms</span><span>Total ${escapeHTML(a.duration_ms)} ms</span></div>${a.error?`<small>${escapeHTML(a.error)}</small>`:""}</div>`).join("")||'<p>No delivery attempts yet.</p>'}
    ${e.status==="dead"&&mode!=="sample"?'<button id="retry" class="primary full">Retry failed event</button>':""}`;
    if($("retry"))$("retry").onclick=async()=>{try{if(mode==="live")await api("/api/events/"+id+"/retry",{method:"POST"});else{e.status="pending";e.limit=e.attempts+5;e.next=Date.now()+1000;}await refresh();}catch(error){notify(error.message);}};
    if(show&&!$("detail").open)$("detail").showModal();
  }catch(error){notify(error.message);}
}
$("events").onclick=event=>{const target=event.target.closest("[data-id]");if(target)detail(Number(target.dataset.id));};
$("detail").addEventListener("close",()=>{activeID=null;attemptReport=null;});
$("export-attempts").onclick=()=>{
  if(!attemptReport)return;
  const {event, attempts, mode:reportMode}=attemptReport;
  // Allowlist the export so payloads and raw delivery errors stay out of handoff files.
  const report={
    schema_version:1,
    source_mode:reportMode==="demo"?"simulation":reportMode==="sample"?"server_sample":"live_server",
    event:{event_id:event.event_id, kind:event.kind, source:event.source, destination:event.destination,
      status:event.status, created:event.created, updated:event.updated},
    attempts:attempts.map(a=>({number:a.number,status:a.status,http_code:a.http_code||null,
      started:a.started,ended:a.ended??null,duration_ms:a.duration_ms,dns_ms:a.dns_ms,tcp_ms:a.tcp_ms,tls_ms:a.tls_ms})),
  };
  const url=URL.createObjectURL(new Blob([JSON.stringify(report,null,2)+"\n"],{type:"application/json"}));
  const link=document.createElement("a");
  link.href=url;
  link.download="tracerelay-"+String(event.event_id).replace(/[^a-zA-Z0-9_.-]/g,"_")+".json";
  link.click();
  setTimeout(()=>URL.revokeObjectURL(url),1000);
};
function resetQuery(){pages=[""];nextCursor="";queryVersion++;}
function filter(value){
  $("filter").value=value;
  document.querySelectorAll(".nav").forEach(n=>n.classList.toggle("active",n.dataset.filter===value));
  if(mode==="live"){resetQuery();refresh();}else render();
}
document.querySelectorAll(".nav").forEach(n=>n.onclick=()=>filter(n.dataset.filter));
$("filter").onchange=()=>filter($("filter").value);
$("search").oninput=()=>{
  if(mode!=="live"){render();return;}
  resetQuery();clearTimeout(searchTimer);searchTimer=setTimeout(refresh,200);
};
$("refresh").onclick=refresh;
$("previous-page").onclick=()=>{if(pages.length>1){pages.pop();nextCursor="";queryVersion++;refresh();}};
$("next-page").onclick=()=>{if(nextCursor){pages.push(nextCursor);nextCursor="";queryVersion++;refresh();}};
$("connect").onclick=()=>$("auth").showModal();
$("sample").onclick=()=>{setMode(mode==="sample"?"demo":"sample");$("search").value="";filter("");refresh();};
$("new-event").onclick=()=>$("create").showModal();
$("auth-form").onsubmit=async e=>{
  e.preventDefault();
  const next=$("token").value.trim();
  try{
    token=next;await api("/api/stats");sessionStorage.setItem("tracerelay-admin",token);
    $("token").value="";$("auth").close();setMode("live");refresh();
  }catch(error){token="";notify("Could not connect: launch the server and verify its token.");$("auth").close();setMode("demo");}
};
$("disconnect").onclick=()=>{token="";sessionStorage.removeItem("tracerelay-admin");$("auth").close();setMode("demo");refresh();};
$("event-form").onsubmit=async e=>{
  e.preventDefault();
  const kind=$("kind").value, failures=Number($("behavior").value);
  const now=new Date().toISOString(),eventID="evt_"+Date.now().toString(36)+Math.random().toString(36).slice(2,6);
  const payload={type:kind,reference:"test-event",failures};
  try{
    if(mode==="live"){await api("/api/events",{method:"POST",body:JSON.stringify({event_id:eventID,source:"dashboard",kind,destination:"demo",payload})});}
    else{demoEvents.unshift({id:Date.now(),event_id:eventID,source:"dashboard",kind,destination:"demo",payload:JSON.stringify(payload,null,2),status:"pending",attempts:0,limit:5,history:[],failures,created:now,updated:now,next:Date.now()+700});}
    $("create").close();$("search").value="";filter("");await refresh();
  }catch(error){notify(error.message);}
};
seedDemo();setMode("demo");refresh();
(async()=>{
  token=sessionStorage.getItem("tracerelay-admin")||"";
  if(token){try{await api("/api/stats");setMode("live");await refresh();}catch{token="";}}
  if(location.pathname==="/"||location.pathname==="/index.html"){
    try{
      const sample=await request("/api/sample");
      $("connect").hidden=sample.headers.get("X-TraceRelay-View")==="public-sample";
      $("sample").hidden=false;
      if(mode==="demo"){setMode("sample");await refresh();}
    }catch{/* Sample is optional. */}
  }
})();
setInterval(refresh,mode==="live"?2500:1000);
