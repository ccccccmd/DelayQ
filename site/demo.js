(function(root){
'use strict'
const T=window.DelayLocale.T
const $=id=>root.getElementById(id)
const shell=root.documentElement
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
// Keep the code selection and the order scenario independent.
const views = [...root.querySelectorAll('.views button')]
const scenarios = [...root.querySelectorAll('#orders button')]
function select(buttons, active) {
  for (const button of buttons) {
    const selected = button === active
    button.setAttribute('aria-pressed', String(selected))
    $(button.getAttribute('aria-controls')).setAttribute('aria-hidden', String(!selected))
  }
}
function showFlow(flow) {
  select(views, views[flow ? 1 : 0])
  root.querySelector('.editor-actions').hidden = flow
  root.querySelector('.order-number').hidden = !flow
}
for (const button of scenarios) {
  button.addEventListener('click', () => select(scenarios, button))
}
for (const button of views) {
  button.hidden = false
  button.addEventListener('click', () => {
    const flow = button.getAttribute('aria-controls') === 'orders'
    showFlow(flow)
    window.DelayLocale.setSection(flow ? '#demo' : '#code')
  })
}
window.addEventListener('hashchange', () => {
  if (location.hash === '#code' || location.hash === '#demo') showFlow(location.hash === '#demo')
})
showFlow(location.hash === '#demo')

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
 applyTheme(shell.dataset.skin==='dark');displayCode(activeCode)
 root.querySelectorAll('[data-copy]').forEach(b=>{clearTimeout(b.copyTick);b.querySelector('span').textContent=T('copy')})
})
})(document);
