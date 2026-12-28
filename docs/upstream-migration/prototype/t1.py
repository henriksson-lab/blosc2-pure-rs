import random,shutil,subprocess,sys,os
from proto import *
seed=int(sys.argv[1]); rounds=int(sys.argv[2]); R=random.Random(seed); D=f'/dev/shm/blosc-design/w{seed}'; os.makedirs(D,exist_ok=True)
Frame.debug=True
def C(v,*a):
    r=subprocess.run([f'./cdrv-{v}',*map(str,a)],capture_output=True,text=True)
    if r.returncode: print('C FAIL',v,a,r.stderr[-500:]); shutil.copy(P,P+'.bad'); sys.exit(1)
V=['v3.1.5','9f8723d1']; P,M=D+'/f.b2f',D+'/f.m'; C(R.choice(V),'create',P,0,M,R.choice([1,3,40]),16384)
cs,vm,ids=rdm(M); vm='' if vm=='-' else vm; cid=10**15+seed*10**9; nops=0; hist={'footer_seen':0,'scan':0,'crash':0}
for rd in range(rounds):
    f=Frame(P); hist['footer_seen' if not f.probed else 'scan']+=1
    if not f.probed and f.n: a=f.free; D=f.D; f.scan(); assert D==f.D and all(any(x<=p and p+l<=x+m for x,m in f.free) for p,l in a),(a,f.free)
    for o in range(R.randint(1,12)):
        k=R.choice('uuuuiadrv') if len(ids)>1 else R.choice('aaiudv')
        if len(ids)==0 and k in'udr': k='a'
        if k=='v' and not ids: k='a'     # changing metadata of an empty frame needs a new file
        if R.random()<.02: k='d' if ids else 'a'
        i=R.randrange(len(ids)+(k=='i')) if k in'uid' and (ids or k=='i') else 0
        cid+=1; nvm=''.join(R.choice('abcdef') for _ in range(R.randint(1,400)))
        crash=R.random()<.15
        if crash: before=open(P,'rb').read(); f.log=[]; oi,ov=ids,vm
        ids,vm=apply(f,ids,vm,k,i,cid,nvm); nops+=1
        if crash:   # process killed after any system call, or inside a large one
            log=f.log; f.log=None; cur=[(j,part) for j in range(len(log)+1) for part in(0,R.random())]
            # the header write is the last one with data
            sw=max([j for j,(p,d) in enumerate(log) if d is not None and p==16]); assert len(log[sw][1])==31
            for j,part in cur:
                b=bytearray(before)
                def put(p,d):
                    if d is None:
                        del b[p:]; b.extend(b'\0'*(p-len(b))); return
                    if len(b)<p: b.extend(b'\0'*(p-len(b)))
                    b[p:p+len(d)]=d
                for p,d in log[:j]: put(p,d)
                if j<len(log) and part and log[j][1] is not None and j!=sw: put(log[j][0],log[j][1][:int(part*len(log[j][1]))])
                open(P+'.c','wb').write(b); new=j>sw; g=Frame(P+'.c'); assert g.cap is None or not g.n,(j,part,len(log)); g.close()
                wrm(M+'.c',cs,(vm if new else ov) or '-',ids if new else oi)
                for v in V: C(v,'verify',P+'.c',0,M+'.c')
                hist['crash']+=1
    f.close(); wrm(M,cs,vm or '-',ids)
    for v in V: C(v,'verify',P,0,M)
    if R.random()<.5 and len(ids)>1:
        v=R.choice(V); C(v,'edit',P,0,M,R.randrange(10**6),R.randint(1,10),R.choice(['uidarsv','v','s','b'+'uuuidar']) if v==V[1] else R.choice(['uidarsv','v','s']),'x')
        for w in V: C(w,'verify',P,0,M)
        cs,vm,ids=rdm(M); vm='' if vm=='-' else vm
print(seed,'ok ops',nops,hist,'n',len(ids),'size',os.path.getsize(P))
