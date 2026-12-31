(function(){
 'use strict'
 const canvas=document.getElementById('glass-hero'),root=document.documentElement
 const ctx=canvas.getContext('2d'),toggle=document.getElementById('pause-sand')
const {cos,sin,PI,sqrt,pow,abs,floor,max,min}=Math,TAU=2*PI
const frac=x=>x-floor(x),sat=x=>min(1,max(0,x)),smooth=x=>{x=sat(x);return x*x*(3-2*x)}
function random(seed){return ()=>(seed=(Math.imul(seed,1664525)+1013904223)>>>0)/4294967296}
const seed=random(202703)
const dust=Array.from({length:23600},()=>[seed(),seed(),seed(),seed(),seed(),seed()+seed()-1])
const hue=(d,side)=>side<0?d?'#ff5980':'#a5093d':d?'#c68bff':'#702497'
function ink(d){return d?'#f4eff6':'#121016'}
function dot(g,x,y,size){g.fillRect(x-size*.5,y-size*.5,size,size)}
/* A counter-rotating pair of particle funnels. Each particle has a fixed radial coordinate
   and moves on a 3D streamline, so no bitmap is deformed or rotated. */
function current(g,t,d){
 const num=g.canvas.width<600?14400:23600
 const red=d?['#ff3b73','#ed3767','#fa4e89','#e0d7db']:['#9d073a','#b41945','#8e0930','#141118']
 const grape=d?['#b15df1','#cf88ff','#bc7ce8','#e5e1ec']:['#691597','#8739ac','#60087a','#18141e']
 const palette=[red,grape]
 const spin=t*.252
 for(let j=0;j<num;j++){
  const [U,V,F,A,D,B]=dust[j],q=frac(U+t*(.050+.008*F))
  let u=abs(q*2-1),s=q<.5?-1:1
  const th=V*TAU+spin+3.8*q+sin(u*3.8+spin)*1.32
  const near=sin(th)
  const edge=u**1.73,body=u**.82
  const r0=5+83*body+151*edge
  const rr=(.45+.55*A**.38)*r0
  const ripple=sin(th*3+3.2*u+t*.45)
  const plane=4+u*183+u**1.6*(17*sin(th*2+t*.4-u*3)+8*ripple)
  const part=j%9
  const r=rr*(1+.14*ripple+.06*sin(th*5+4*u))+(part===1?B*38:B*3.5)*(u+.02)
  const z=near*r
  const x=cos(th)*r+16*sin(q*6.28+t*.25)*u+7*sin(u*4+spin)*s
  const y=s*plane+.244*z+4*B*u
  const dense=.62+.38*sin(8*th+sin(u*2)*3.5+4*q)
  const fac=1-smooth((u-.77)*4.4)
  const strength=.10+.86*fac
  const tint=A<.9-.72*u
  const c=palette[s<0?0:1]
  g.fillStyle=tint?c[part%3]:c[3]
  g.globalAlpha=(.25+.7*dense)*strength*(.46+.52*F)*(.8+.17*near)
  const radius=(.77+1.63*D)*(.63+.57*u)*(g.canvas.width<600?1.52:1.17)
  dot(g,x,y,radius)
 }
 g.globalAlpha=1
 for(let i=0;i<280;i++){
   const [u,x,z,v,k,b]=dust[390+i]
   const a=frac(u+t*(.094+.021*k)),s=a<.5?-1:1,m=abs(a*2-1)
   const r=(3+pow(m,1.13)*205)*(1+v*.39),w=TAU*x+4*a+spin
   g.fillStyle=i%4===0?ink(d):hue(d,s)
   g.globalAlpha=.84*sin(PI*a)**.48
   const size=1.4+3.5*z**4
   dot(g,cos(w)*r,(a-.5)*418+sin(w)*.225*r,size)
 }
 g.globalAlpha=1
}
 const motion=matchMedia('(prefers-reduced-motion: reduce)')
 let seconds=0,visible=true,stopped=motion.matches,raf=0,last=0
 function paint(t){
  ctx.setTransform(canvas.width/640,0,0,canvas.height/600,0,0)
  ctx.clearRect(0,0,640,600)
  ctx.translate(320,300)
  current(ctx,t,root.dataset.skin==='dark')
 }
 function resize(){
  const css=canvas.clientWidth
  if(css<=0)return
  const dpr=Math.min(2,window.devicePixelRatio||1.4)
  const width=Math.min(1280,Math.max(320,Math.ceil(Math.round(css*Math.max(1.3,dpr))/16)*16))
  if(canvas.width!==width){canvas.width=width;canvas.height=width*15/16}
  if(visible)paint(seconds)
 }
 function run(){return visible&&!document.hidden&&!stopped}
 function tick(now){
  raf=0
  if(!run())return
  const elapsed=last?now-last:34
  if(elapsed>=31){
   if(last)seconds+=Math.min(elapsed,90)/1000*(root.hasAttribute('data-playing')?1.65:1)
   last=now;paint(seconds)
  }
  raf=requestAnimationFrame(tick)
 }
 function update(){
  if(raf)cancelAnimationFrame(raf)
  raf=last=0
  root.toggleAttribute('data-still',stopped)
  const label=window.DelayLocale.T(stopped?'playSand':'pauseSand')
  toggle.setAttribute('aria-label',label);toggle.title=label
  if(!document.hidden&&visible)resize()
  if(run())raf=requestAnimationFrame(tick)
 }
 toggle.addEventListener('click',()=>{stopped=!stopped;update()})
 motion.addEventListener('change',e=>{stopped=e.matches;update()})
 document.addEventListener('delay-language',update)
 document.addEventListener('visibilitychange',update)
 window.addEventListener('pagehide',()=>{if(raf)cancelAnimationFrame(raf);raf=last=0})
 window.addEventListener('pageshow',update)
 document.getElementById('theme').addEventListener('click',()=>paint(seconds))
 if(typeof IntersectionObserver==='function')new IntersectionObserver(([e])=>{visible=e.isIntersecting;update()}).observe(canvas)
 if(typeof ResizeObserver==='function')new ResizeObserver(resize).observe(canvas)
 else window.addEventListener('resize',resize)
 update()
})()
