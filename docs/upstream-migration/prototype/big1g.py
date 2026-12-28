# cost of one edit at three sizes, same prototype; chunk 64 KB stored, 16 / 16,384 / 1,000,000 chunks (real strides, holes as data)
import time; from proto import *
B='/dev/shm/blosc-design/'
def io(): d=dict(l.split(': ') for l in open('/proc/self/io').read().split('\n') if l); return int(d['rchar']),int(d['wchar'])
for n,cs in((16,65536),(1000,1048576),(1000000,1048576)):
    os.system(f'./mkbig {B}s.b2f {B}s.m {n} {cs} >/dev/null'); f=Frame(B+'s.b2f'); f.op('u',3,10**15+1); f.close()
    a=io(); t=time.time(); f=Frame(B+'s.b2f'); t=time.time()-t; b=io(); r=[]
    for k in 'uida':
        c=io(); t1=time.time(); f.op(k,5,10**15+5); t1=time.time()-t1; d=io(); r.append(f'{k}: read {d[0]-c[0]-0} written {d[1]-c[1]} {t1*1e3:.1f} ms')
    print(n,'chunks, frame',f.flen,'open: read',b[0]-a[0],'%.1f ms'%(t*1e3),'|',' | '.join(r),flush=True); f.close(); os.truncate(B+'s.b2f',0)
