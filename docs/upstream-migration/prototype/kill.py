import sys,random,time,subprocess,os,signal; from proto import *
B='/dev/shm/blosc-design/'; P,M,J=B+'k.b2f',B+'k.m',B+'k.j'
def ops(ids,n0,seed,upto=None,f=None):
    R=random.Random(seed); j=0
    while upto is None or j<upto:
        k=R.choice('uuuiad') if len(ids)>5 else 'a'; i=R.randrange(len(ids)); c=10**15+n0*10**6+j
        if f: os.pwrite(f[1],b'%10d'%j,0); f[0].op(k,i,c)
        ids=ids[:i]+[c]+ids[i+1:] if k=='u' else ids[:i]+[c]+ids[i:] if k=='i' else ids+[c] if k=='a' else ids[:i]+ids[i+1:]
        j+=1
    return ids
if len(sys.argv)>1:
    cs,vm,ids=rdm(M); fd=os.open(J,os.O_RDWR|os.O_CREAT); os.pwrite(fd,b'%10d'%0,0); f=Frame(P); assert f.cap is None; ops(ids,int(sys.argv[1]),int(sys.argv[1]),None,(f,fd))
else:
    subprocess.run(['./cdrv-9f8723d1','create',P,'0',M,'50','262144']); R=random.Random(9); old=new=0; tot=0
    for r in range(100):
        open(J,'w').write('%10d'%0); p=subprocess.Popen([sys.executable,'kill.py',str(r)]); time.sleep(.25+R.random()*.25); p.send_signal(signal.SIGKILL); p.wait()
        j=int(open(J).read()); cs,vm,ids=rdm(M); a=ops(ids,r,r,j); b=ops(ids,r,r,j+1); tot+=j; got=None
        for name,x in(('old',a),('new',b)):
            wrm(M,cs,'-',x); q=subprocess.run(['./cdrv-'+R.choice(['v3.1.5','9f8723d1']),'verify',P,'0',M],capture_output=True)
            if q.returncode==0: got=name; break
        assert got,(r,j,q.stderr); old+=got=='old'; new+=got=='new'
    print('100 kills with SIGKILL,',tot,'edits: file had the version before the running edit',old,'times, after it',new,'times, never anything else')
