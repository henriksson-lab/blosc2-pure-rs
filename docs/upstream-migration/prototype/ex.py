from proto import *
import subprocess
P,M='data/ex.b2f','data/ex.m'; subprocess.run(['./cdrv-9f8723d1','create',P,'0',M,'4','4096']); cs,vm,ids=rdm(M); vm=''; Frame.debug=True; f=Frame(P)
def show(t):
    v=[(int(o),int(o)+f.clen(int(o)),f'chunk {i}') for i,o in enumerate(f.off) if o>=0]+[(a,a+l,'free') for a,l in f.free]
    i=struct.unpack('<i',os.pread(f.fd,4,f.base+f.H+f.cb+12))[0]; e=f.flen-f.H; v+=[(f.cb,f.cb+i,'index'),(f.cb+i,e-f.tl,'list'),(e-f.tl,e,'trailer')]
    print(t,'| header: len',f.flen,'cbytes',f.cb,'nbytes',f.nb,'|',' '.join(f'[{a},{b}) {n};' for a,b,n in sorted(v) if b>a),'file',os.path.getsize(P))
show('made by C')
for k,i,c in(('u',1,1002),('u',1,1010),('d',0,0),('i',1,1007),('a',0,1003),('u',2,1004)):
    f.log=[]; ids,vm=apply(f,ids,vm,k,i,c,''); f.tl=len(f.trailer); show({'u':f'update {i}','d':f'delete {i}','i':f'insert {i}','a':'append'}[k]); print('    writes:',[(p,len(d)) if d is not None else f'set length {p}' for p,d in f.log])
wrm(M,cs,'-',ids)
