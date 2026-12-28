# vlmetalayer edit by C keeps the free list, all others drop it; frame at an offset with other data around it
from proto import *
import subprocess,shutil
def C(v,*a): r=subprocess.run([f'./cdrv-{v}',*map(str,a)],capture_output=True,text=True); return r.returncode,r.stderr[-300:]
for v in('v3.1.5','9f8723d1'):
    for kinds in('v','r','s','u','i','a','d')+(('buubuuuuu',) if v[0]=='9' else ()):
        C('v3.1.5','create','data/x.b2f',0,'data/x.m',30,16384); cs,vm,ids=rdm('data/x.m'); f=Frame('data/x.b2f'); vm=''
        for j in range(20): ids,vm=apply(f,ids,vm,'u' if j%3 else 'v',j,10**15+j,'hello%d'%j)
        f.close(); wrm('data/x.m',cs,vm,ids); s0=os.path.getsize('data/x.b2f')
        rc=C(v,'edit','data/x.b2f',0,'data/x.m',5,4,kinds,'x'); f=Frame('data/x.b2f'); print(v,kinds,rc,'free list kept' if not f.probed else 'list gone','gaps',sum(l for _,l in f.free),'cb',f.cb,'size',s0,os.path.getsize('data/x.b2f')); f.close()
# at an offset
C('v3.1.5','create','data/y.b2f',0,'data/y.m',30,16384); d=open('data/y.b2f','rb').read(); open('data/z.b2f','wb').write(b'J'*777+d)
f=Frame('data/z.b2f',777); cs,vm,ids=rdm('data/y.m'); vm=''
for j in range(40): ids,vm=apply(f,ids,vm,'uiadv'[j%5],j%30,10**15+j,'hello%d'%j)
f.close(); wrm('data/z.m',cs,vm,ids)
for v in('v3.1.5','9f8723d1'): print('offset',v,C(v,'verify','data/z.b2f',777,'data/z.m'),C(v,'edit','data/z.b2f',777,'data/z.m',9,30,'uidarsv','x'), open('data/z.b2f','rb').read(777)==b'J'*777)
# frame followed by other data: what does C do?
for v in('v3.1.5','9f8723d1'):
    open('data/z.b2f','wb').write(d+b'K'*5000); C('v3.1.5','create','data/q',0,'data/y.m',30,16384)
    print('trailing junk',v,'verify',C(v,'verify','data/z.b2f',0,'data/y.m'),'update',C(v,'edit','data/z.b2f',0,'data/y.m',9,1,'u','x'),'junk left',open('data/z.b2f','rb').read().count(b'K'*1000))
