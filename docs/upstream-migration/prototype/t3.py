from proto import *
import subprocess
def C(v,*a): r=subprocess.run([f'./cdrv-{v}',*map(str,a)],capture_output=True,text=True); return r.returncode,r.stderr[-200:].strip()
C('v3.1.5','create','data/y.b2f',0,'data/y.m',30,16384); d=open('data/y.b2f','rb').read()
for v in('v3.1.5','9f8723d1'):
  for ours in(0,1):
    for k in 'uiadrvs':
        open('data/z.b2f','wb').write(b'J'*777+d); cs,vm,ids=rdm('data/y.m'); vm=''
        if ours:
            f=Frame('data/z.b2f',777)
            for j in range(40): ids,vm=apply(f,ids,vm,'uiadv'[j%5],j%30,10**15+j,'hello%d'%j)
            f.close()
        wrm('data/z.m',cs,vm or '-',ids)
        print(v,'our edits first' if ours else 'plain C frame',k,'verify',C(v,'verify','data/z.b2f',777,'data/z.m'),'edit',C(v,'edit','data/z.b2f',777,'data/z.m',9,3,k,'x'),'prefix ok',open('data/z.b2f','rb').read(777)==b'J'*777)
