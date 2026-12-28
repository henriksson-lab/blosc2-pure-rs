from proto import *; import random,subprocess
B='/dev/shm/blosc-design/'; Frame.debug=True
def C(v,*a): r=subprocess.run([f'./cdrv-{v}',*map(str,a)],capture_output=True,text=True); return r.returncode,r.stderr[-200:].strip()
R=random.Random(4); P,M=B+'e.b2f',B+'e.m'
# 1. a frame at an offset with foreign data behind it
C('v3.1.5','create',P,0,M,40,16384); cs,vm,ids=rdm(M); vm=''; f=Frame(P)
for j in range(30): ids,vm=apply(f,ids,vm,'u',R.randrange(40),10**15+j,'')
f.close(); d=open(P,'rb').read(); pre,suf=b'J'*5000,b'FOREIGN!'*999; open(P,'wb').write(pre+d+suf)
f=Frame(P,5000); done=no=0
for j in range(200):
    try: ids,vm=apply(f,ids,vm,R.choice('uuudv') if len(ids)>25 else 'u',R.randrange(len(ids)),10**15+100+j,'x%d'%j); done+=1
    except NoRoom: no+=1
    x=open(P,'rb').read(); assert x[:5000]==pre and x.endswith(suf) and len(x)==5000+len(d)+len(suf)
    if j%20==0: f.close(); f=Frame(P,5000); assert f.cap is not None
f.close(); wrm(M,cs,vm or '-',ids); print('frame between other data: edits done',done,'refused, no room',no,[C(v,'verify',P,5000,M) for v in('v3.1.5','9f8723d1')])
# 2. go on after crashes
C('9f8723d1','create',P,0,M,30,16384); cs,vm,ids=rdm(M); vm=''; crashes=0
for j in range(400):
    f=Frame(P); assert f.cap is None; before=bytearray(open(P,'rb').read()); f.log=[]; old=(ids,vm)
    k=R.choice('uuuiadv'); ids,vm=apply(f,ids,vm,k,R.randrange(len(ids)),10**15+j,'y%d'%j); f.close()
    if R.random()<.5:
        cut=R.randrange(len(f.log)+1); sw=max(i for i,(p,x) in enumerate(f.log) if x is not None and p==16)
        for p,x in f.log[:cut]:
            if x is None: del before[p:]; before.extend(b'\0'*(p-len(before)))
            else:
                if len(before)<p: before.extend(b'\0'*(p-len(before)))
                before[p:p+len(x)]=x
        open(P,'wb').write(before); crashes+=1
        if cut<=sw: ids,vm=old
    if len(ids)<5: ids,vm=(lambda f:apply(f,ids,vm,'a',0,10**15+9999+j,''))(Frame(P))
    if j%20==0: wrm(M,cs,vm or '-',ids); r=[C(v,'verify',P,0,M)[0] for v in('v3.1.5','9f8723d1')]; assert r==[0,0],r
wrm(M,cs,vm or '-',ids); print('400 edits, one per opening, with',crashes,'crashes in between',[C(v,'verify',P,0,M) for v in('v3.1.5','9f8723d1')],'chunks',len(ids),'size',os.path.getsize(P),'live',sum(Frame(P).clen(int(o)) for o in Frame(P).off))
# 3. size under many edits, and appends
Frame.debug=False
C('9f8723d1','create',P,0,M,300,16384); cs,vm,ids=rdm(M); f=Frame(P)
for j in range(6000):
    f.op('u',R.randrange(f.n),10**15+j)
    if j%1500==1499: L=sum(f.clen(int(o)) for o in f.off); print(j+1,'updates of 300 chunks: live',L,'frame',f.flen,'unused %.1f%%'%(100*(f.flen-L)/L),'index+list',f.flen-f.H-f.cb)
f.close(); C('9f8723d1','create',P,0,M,1,16384); f=Frame(P)
for j in range(3000): f.op('a',0,10**15+j)
L=sum(f.clen(int(o)) for o in f.off); print('3000 appends: live',L,'frame',f.flen,'unused %.2f%%'%(100*(f.flen-L)/L),'gaps',len(f.free)); f.close()
# 4. empty it and fill it again
f=Frame(P)
while f.n: f.op('d',f.n//2)
print('emptied: frame',f.flen); wrm(M,cs,'-',[]); print([C(v,'verify',P,0,M) for v in('v3.1.5','9f8723d1')]); f.op('a',0,77); f.op('a',0,78); f.close(); wrm(M,cs,'-',[77,78]); print([C(v,'verify',P,0,M) for v in('v3.1.5','9f8723d1')],os.path.getsize(P))
