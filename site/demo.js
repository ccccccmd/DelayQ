(function(root){
'use strict'
const T=window.DelayLocale.T
const $=id=>root.getElementById(id)
const start=['scheduled',1800,0,0,'queued',0]
const ready=['ready',0,0,1,'moveToStream',3900]
const work=['checkingPayment',0,0,2,'unpaid',1200]
const ack=['acknowledged',0,0,3,'closeOrder',1300]
const plans=[
[start,ready,work,ack],
[[...start.slice(0,4),'paymentScheduled',0],['paid',1200,0,1,'paymentReceived',2400],['canceled',1200,0,2,'cancelSuccess',1500]],
[[...start.slice(0,4),'firstCheckFails',0],['failed',0,0,1,'requeued',3900],['retryPending',5,5,2,'retryDelay',1350],['retrying',0,0,2,'retryCount',1750],ack],
[[...start.slice(0,4),'workerStops',0],['workerCrash',0,0,1,'pendingMessage',3900],['awaitingClaim',60,60,1,'idleDelay',1450],['claimed',0,0,2,'secondWorker',2400],['acknowledged',0,0,3,'claimComplete',1500]]
]
let mode=0,index=0,playing=false,elapsed=0,last=0,frame=0
const shell=root.documentElement
const picker=$('scenario')
const two=n=>String(n).padStart(2,'0')
const theme=$('theme')
function applyTheme(dark){
  const key=dark?'dark':'light'
  shell.dataset.skin=key;shell.dataset.tone=key
  const label=T(dark?'lightMode':'darkMode')
  theme.setAttribute('aria-label',label)
  theme.title=label
  root.querySelector('meta[name="theme-color"]').setAttribute('content',dark?'#121214':'#f9f9f7')
}
applyTheme(location.hash==='#dark'||new URLSearchParams(location.search).get('theme')==='dark')
theme.addEventListener('click',()=>applyTheme(shell.dataset.skin!=='dark'))
function showTime(value){
  const whole=Math.max(0,Math.ceil(value))
  const display=two(Math.floor(whole/60))+':'+two(whole%60)
  if($('time').textContent!==display) $('time').textContent=display
}
function showPosition(r){
 const p=(index+r)/(plans[mode].length-1)
 shell.style.setProperty('--progress',Math.min(100,p*100)+'%')
}
function render(){
 const [name,t,,step,message]=plans[mode][index]
 $('state').textContent=T(name)
 $('outcome').textContent=T(message)
 showTime(t)
 showPosition(0)
 buttons()
}
function buttons(){
 const end=index===plans[mode].length-1
 const action=T(playing?'pauseDemo':end?'replayDemo':index||elapsed?'resumeDemo':'playDemo')
 const next=T(end?'backToStart':'nextStep')
 $('play').setAttribute('aria-label',action);$('play').title=action
 $('step').setAttribute('aria-label',next);$('step').title=next
 shell.toggleAttribute('data-playing',playing)
}
function stop(){playing=false;cancelAnimationFrame(frame);buttons()}
function choose(i){stop();mode=i;index=0;elapsed=0;render()}
function tick(now){
 if(!playing)return
 elapsed+=Math.min(100,Math.max(0,now-last));last=now
 const row=plans[mode][index],next=plans[mode][index+1]
 if(!next){stop();return}
 if(elapsed>=next[5]){
  index++;elapsed=0
  if(index===plans[mode].length-1)playing=false
  render()
 } else {
  const r=elapsed/next[5]
  if(row[1]>next[1])showTime(row[1]+(next[1]-row[1])*r)
  showPosition(r)
 }
 if(playing)frame=requestAnimationFrame(tick)
}
picker.addEventListener('change',()=>choose(Number(picker.value)))
picker.value='0'


$('play').onclick=()=>{
  if(playing){stop();return}
  if(index===plans[mode].length-1)choose(mode)
  playing=true;buttons();last=performance.now();frame=requestAnimationFrame(tick)
}
$('step').onclick=()=>{stop();index=(index+1)%plans[mode].length;elapsed=0;render()}
$('reset').onclick=()=>choose(mode)
root.addEventListener('visibilitychange',()=>{if(root.hidden)stop()})
render()
const reg=(lines)=>'using DelayQ;\n\nbuilder.Services.AddDelayQ(q =>\n{\n    q.UseRedis(builder.Configuration\n        .GetConnectionString("Redis"));\n'+lines+'\n});'
const snippets=[
['Program.cs',reg('    q.MaxConcurrency = 4;\n    q.AddQueue<OrderTimeout, OrderHandler>(\n        o => o.QueueName = "order-timeout");'),'oneQueueTip'],
['Program.cs',reg('    q.MaxRetries = 3;\n    q.AddQueue<OrderTimeout, OrderHandler>();\n    q.AddQueue<Reminder, ReminderHandler>();'),'severalQueuesTip'],
['Program.cs',reg('    q.MaxConcurrency = 2;\n    q.AddHandlersFromAssemblyContaining<Program>();'),'scanTip'],
['Checkout.cs','var id = await queue.EnqueueAsync(\n    new OrderTimeout("A42"),\n    TimeSpan.FromMinutes(30),\n    "timeout-A42");\n\n// callbackComment\nbool cancelled = await queue.CancelAsync(id);','enqueueTip']
]
let activeCode=0
const mobile=typeof matchMedia==='function'?matchMedia('(max-width:639px)'):null
const compact=source=>source
  .replace('builder.Services.AddDelayQ(q =>\n{\n    q.UseRedis(builder.Configuration\n        .GetConnectionString("Redis"));','var redis = builder.Configuration\n    .GetConnectionString("Redis");\n\nbuilder.Services.AddDelayQ(q =>\n{\n    q.UseRedis(redis);')
  .replaceAll('OrderTimeout, OrderHandler>','OrderTimeout,\n        OrderHandler>')
  .replaceAll('Reminder, ReminderHandler>','Reminder,\n        ReminderHandler>')
  .replace('OrderHandler>(\n        o => o.QueueName','OrderHandler>(o =>\n        o.QueueName')
  .replace('    q.AddHandlersFromAssemblyContaining<Program>();','    q.AddHandlersFromAssemblyContaining\n        <Program>();')
  .replace('bool cancelled = await queue.CancelAsync(id);','bool cancelled =\n    await queue.CancelAsync(id);')
mobile?.addEventListener('change',()=>displayCode(activeCode))
function displayCode(k){
   activeCode=k
   const [file,source,note]=snippets[k]
   const code=(mobile?.matches?compact(source):source).replace('callbackComment',T('callbackComment'))
   $('file').textContent=file;$('tip').textContent=T(note)
   const escape=s=>s.replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;')
   const pattern=/("[^"\n]*"|\/\/[^\n]*|\b(?:var|await|new|bool|using)\b|\b[A-Z]\w*(?=[(<])|\b[A-Z]\w*\b|\b\d+\b)/g
   $('snippet').innerHTML=code.split(pattern).map((t,i)=>{
       if(i%2===0)return escape(t)
       let cls=t[0]==='"'||t.startsWith('//')?'str':/^\d/.test(t)?'num':/^[a-z]/.test(t)?'kw':/^(Use|Add|Enqueue|Cancel|From|Get)/.test(t)?'fn':'type'
       return '<span class="'+cls+'">'+escape(t)+'</span>'
   }).join('')
   root.querySelectorAll('[data-code]').forEach((b,i)=>b.setAttribute('aria-pressed',String(k===i)))
}
root.querySelectorAll('[data-code]').forEach((b,i)=>b.addEventListener('click',()=>displayCode(i)))
displayCode(0)
root.querySelectorAll('[data-copy]').forEach(b=>b.addEventListener('click',async()=>{
   let ok=false
   const s=$(b.dataset.copy),label=b.querySelector('span')
   try{await navigator.clipboard.writeText(s.textContent);ok=true}catch{
      const selection=window.getSelection(),range=root.createRange();range.selectNodeContents(s);selection.removeAllRanges();selection.addRange(range)
      try{ok=root.execCommand('copy')}catch{}
      if(ok)selection.removeAllRanges()
   }
   label.textContent=T(ok?'copied':'manualCopy')
   clearTimeout(b.copyTick);b.copyTick=setTimeout(()=>label.textContent=T('copy'),1700)
}))
root.addEventListener('delay-language',()=>{
 const [name,t,,step,message]=plans[mode][index]
 $('state').textContent=T(name); $('outcome').textContent=T(message)
 applyTheme(shell.dataset.skin==='dark');buttons();displayCode(activeCode)
 root.querySelectorAll('[data-copy]').forEach(b=>{clearTimeout(b.copyTick);b.querySelector('span').textContent=T('copy')})
})
})(document);
