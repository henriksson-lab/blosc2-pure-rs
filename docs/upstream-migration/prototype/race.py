import subprocess,time,random,sys; from proto import *
NB=1 if float(sys.argv[1]) else 300
PAUSE=float(sys.argv[1])
def go(writer,reader,re):
    P,M='data/r.b2f','data/r.m'; subprocess.run(['./cdrv-v3.1.5','create',P,'0',M,'100','65536']); 
    rd=subprocess.Popen([f'./cdrv-{reader}','hammer',P,'0',M,'4']+(['re'] if re else []),stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,text=True); t=time.time(); n=0
    if writer=='ours':
        f=Frame(P); R=random.Random(1)
        while time.time()-t<3.5: f.op('u',R.randrange(f.n),10**15+n); n+=1; time.sleep(PAUSE)
        f.close()
    else:
        while time.time()-t<3.5: subprocess.run([f'./cdrv-{writer}','edit',P,'0',M,str(n+3),str(NB),'u'],stderr=subprocess.DEVNULL); n+=NB; time.sleep(PAUSE)
    print(f'writer {writer:9} ({n/3.5:.0f} updates/s) reader {reader:9}','reopens each time' if re else 'stays open      ',rd.communicate()[0].strip() or f'reader ended with code {rd.returncode} (negative: signal)',flush=True)
for re in(0,1):
  for reader in('v3.1.5','9f8723d1'):
    for w in('9f8723d1','ours'): go(w,reader,re)
