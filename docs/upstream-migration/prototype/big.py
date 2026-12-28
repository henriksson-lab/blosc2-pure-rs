import time,sys; from proto import *
def io(): d=dict(l.split(': ') for l in open('/proc/self/io').read().split('\n') if l); return int(d['rchar']),int(d['wchar'])
P='data/big.b2f'; cs,vm,ids=rdm('data/big.m'); vm=''
r0=io(); t=time.time(); f=Frame(P); print('open, no list: %.2fs'%(time.time()-t),'headers read',f.probed,'read',io()[0]-r0[0],'gaps',len(f.free))
f.close(); 
import random; R=random.Random(5)
f=Frame(P)
for j,k in enumerate('uidavuidauuuuuuuuuuu'):
    i=R.randrange(len(ids)); c=10**15+j; gen(c,cs); a=io(); t=time.time(); ids,vm=apply(f,ids,vm,k,i,c,'x%d'%j); t=time.time()-t; b=io()
    print(k,'%.3fs'%t,'read',b[0]-a[0],'written',b[1]-a[1],'of it index+trailer',f.flen-f.H-f.cb,'gaps',len(f.free),'frame',f.flen,'disk',os.stat(P).st_blocks*512)
f.close(); wrm('data/big.m',cs,vm or '-',ids)
a=io(); t=time.time(); f=Frame(P); print('open with list: %.3fs'%(time.time()-t),'headers',f.probed,'read',io()[0]-a[0])
