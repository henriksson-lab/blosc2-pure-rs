"""Prototype: in-place, copy-on-write editing of contiguous Blosc2 frames. Not production code."""
import ctypes,os,struct,sys,bisect,hashlib,numpy as np
S='/tmp/frames'
L=ctypes.CDLL(S+'/build/9f8723d1/blosc/libblosc2.so'); L.blosc2_init()
G=ctypes.CDLL(S+'/design/glib.so')
for f in('blosc2_compress',): getattr(L,f).argtypes=[ctypes.c_int]*2+[ctypes.c_int32,ctypes.c_void_p,ctypes.c_int32,ctypes.c_void_p,ctypes.c_int32]
L.blosc2_decompress.argtypes=[ctypes.c_void_p,ctypes.c_int32,ctypes.c_void_p,ctypes.c_int32]
G.gen.argtypes=[ctypes.c_int64,ctypes.c_void_p,ctypes.c_int32]
G.headers.argtypes=[ctypes.c_int,ctypes.c_int64,ctypes.c_void_p,ctypes.c_int64,ctypes.c_void_p]; G.headers.restype=ctypes.c_int64
def comp(b,ts):
    o=ctypes.create_string_buffer(len(b)+32); r=L.blosc2_compress(5,1,ts,bytes(b),len(b),o,len(b)+32); assert r>0; return o.raw[:r]
def dec(c,n):
    o=np.empty(n,np.uint8); r=L.blosc2_decompress(bytes(c),len(c),o.ctypes.data,n); assert r==n,(r,n); return o
def gen(i,n):
    o=ctypes.create_string_buffer(n); G.gen(i,o,n); return o.raw
MAGIC=b'b2free\0\1'; FT=8+4+4+8+16   # magic, count, payload length, end of the chunks, hash
MK=32
def marker(flen,end):   # at the end of a frame: the file up to `end` (relative to the frame) is spare space of this frame
    b=b'b2spare\1'+struct.pack('<qq',flen,end); return b+hashlib.blake2b(b,digest_size=8).digest()
class NoRoom(Exception): pass
class Frame:
    def __init__(s,path,off=0,log=None):
        s.path=path; s.base=off; s.fd=os.open(path,os.O_RDWR); s.log=log; s.probed=0
        h=os.pread(s.fd,87,off); s.H=struct.unpack('>i',h[11:15])[0]; s.h=bytearray(os.pread(s.fd,s.H,off))
        g=lambda a,f:struct.unpack_from(f,s.h,a)[0]
        s.flen,s.nb,s.cb,s.cs=g(16,'>q'),g(30,'>q'),g(39,'>q'),g(58,'>i')
        s.n=-(-s.nb//s.cs) if s.nb else 0
        t=os.pread(s.fd,25,off+s.flen-25); s.tl=struct.unpack('>I',t[3:7])[0]; assert t[2]==0xce
        s.D=0; s.known=False; s.free=[]     # (start,len) relative to the data section
        end=s.flen-s.H               # relative end of the frame
        s.vl=None
        if s.n:
            blob=os.pread(s.fd,s.flen-s.tl-s.H-s.cb,off+s.H+s.cb); ic=struct.unpack('<i',blob[12:16])[0]
            s.idx=blob[:ic]; s.off=dec(s.idx,8*s.n).view('<i8').copy()
            s.trailer=os.pread(s.fd,s.tl,off+s.flen-s.tl)
            sl=blob[ic:]
            if len(sl)>=FT and sl[-FT:-FT+8]==MAGIC:
                cnt,pl,D=struct.unpack('<IIq',sl[-FT+8:-FT+24]); pay=sl[-FT-pl:-FT]
                if s.bind(s.cb,s.idx,pay,D)==sl[-16:]:
                    s.known=True
                    if cnt: s.free=[tuple(x) for x in dec(pay,16*cnt).view('<i8').reshape(-1,2).tolist()]
                    if s.cb>D: s.free.append((D,s.cb-D))
                    s.D=D
        else:
            s.off=np.empty(0,'<i8'); s.trailer=os.pread(s.fd,s.tl,off+s.H); s.idx=b''; s.free=[]; s.known=True
            s.cb=0
        if not s.known: s.scan()
        s.limits()
    def limits(s):   # s.cap: end of the space that is ours, None if it can grow
        size=os.fstat(s.fd).st_size-s.base; rest=size-s.flen; s.cap=None
        if rest>0:
            m=os.pread(s.fd,MK,s.base+s.flen); end=struct.unpack('<q',m[16:24])[0] if len(m)==MK else -1
            if rest<MK and m[:16]==marker(s.flen,0)[:min(16,rest)]: pass   # killed while writing the marker
            elif len(m)==MK and m==marker(s.flen,end): s.cap=None if size in(end,s.flen+MK) else end if size>end else s.flen+MK
            else: s.cap=s.flen
    def bind(s,cb,idx,pay,D): return hashlib.blake2b(struct.pack('<qiq',cb,s.H,D)+idx+pay,digest_size=16).digest()
    def scan(s):   # slow way: all chunk headers
        st=np.sort(s.off[s.off>=0]); cb=np.zeros(len(st),'<i4'); assert G.headers(s.fd,s.base+s.H,st.ctypes.data,len(st),cb.ctypes.data)==len(st)
        e=0; s.free=[]
        for a,l in zip(st.tolist(),cb.tolist()):
            assert a>=e
            if a>e: s.free.append((e,a-e))
            e=a+l
        if s.cb>e: s.free.append((e,s.cb-e))
        s.D=e
        s.known=True; s.probed=len(st)
    def w(s,pos,data):
        if s.log is not None: s.log.append((pos,bytes(data)))
        assert os.pwrite(s.fd,data,pos)==len(data)
    def trunc(s,n):
        if s.log is not None: s.log.append((n,None))
        os.ftruncate(s.fd,n)
    def clen(s,o): return struct.unpack('<i',os.pread(s.fd,4,s.base+s.H+o+12))[0] if o>=0 else 0
    @staticmethod
    def take(free,a,n):
        for i,(x,l) in enumerate(free):
            if x<=a and a+n<=x+l:
                free[i:i+1]=[p for p in((x,a-x),(a+n,x+l-a-n)) if p[1]>0]; return
        raise AssertionError
    @staticmethod
    def merge(free):
        out=[]
        for a,l in sorted(free):
            if out and out[-1][0]+out[-1][1]>=a:
                assert out[-1][0]+out[-1][1]==a,'overlap'; out[-1][1]+=l
            else: out.append([a,l])
        return [tuple(x) for x in out]
    def commit(s,newoff,chunk=None,at=None,freed=(),trailer=None,nb=None):
        """chunk goes to index `at` of newoff; freed: (offset,len) that only the present version uses"""
        INF=1<<60; end=s.flen-s.H; old=(s.cb,end-s.cb) if s.n else (0,end)
        INF0=INF if s.cap is None else s.cap-s.flen
        free=s.free+([(end+MK,INF0-MK)] if INF0>MK else [])     # nothing of the present version lies here; the marker stays
        writes=[]; B=s.base+s.H; newoff=newoff.copy()
        if chunk is not None:
            sp=(chunk[31]>>4)&7
            if sp in(1,2,3): newoff[at]=np.int64(np.uint64((1<<63)+(sp<<56)).astype('<i8'))
            else:
                c=[(a>=s.D,l if a<s.D else a,a) for a,l in free if l>=len(chunk)]; a=min(c+[(9,0,-1)])[2]
                if a<0: raise NoRoom
                # tightest gap; behind all chunks only if none fits
                s.take(free,a,len(chunk)); newoff[at]=a; writes.append((B+a,chunk)); s.maxc=max(getattr(s,'maxc',0),len(chunk))
        trailer=trailer or s.trailer; n=len(newoff); nb=s.nb if nb is None else nb
        # end of the live chunks: free space right below the end of all data tells it without lengths
        top=[(end,INF)]
        if chunk is not None and newoff[at]>=end: a=int(newoff[at]); s.take(top,a,len(chunk))
        gaps=[g for g in free if g[0]<end]+top+[old]
        if len(freed):
            o=freed[0][0]; live=newoff[newoff>=0]; lo=live[live<o]; hi=live[live>o]
            pe=0
            if len(lo): p=int(lo.max()); pe=p+(len(chunk) if chunk is not None and at is not None and int(newoff[at])==p else s.clen(p))
            nx=int(hi.min()) if len(hi) else end+INF
            gaps=[(a,l) for a,l in gaps if not(pe<=a<nx)]+[(pe,nx-pe)]
        after=s.merge(gaps)   # free once this version is the present one
        mean=(after[-1][0])//max(len(newoff),1)
        after=[g for g in after[:-1] if g[1]>=max(32,mean//16)]+after[-1:]   # small ones are found again with a neighbour
        assert after[-1][0]+after[-1][1]==end+INF,(after[-3:],end)
        D=after[-1][0]
        if n==0:
            room=len(trailer)
            assert all(not(a<room and a+l>0) for a,l in s.used()),'last chunk in the way: move it first'
            T=trailer; P=0; cb=0; flen=s.H+len(T); idx=b''; fr=[]
        else:
            idx=comp(newoff.tobytes(),8); R=2*getattr(s,'maxc',0)
            size=MK+len(idx)+FT+len(trailer)+16*(len(after)+3)+32 # bound for the free list
            P=min(max(a,D+R) if a+l-max(a,D+R)>=size+4096 or l>=INF//2 else INF for a,l in free+[(INF,1)])
            if P>=INF: raise NoRoom
            want=(s.flen+1)%4096   # another frame length than the last 4095 versions had
            fr=after[:-1]   # all others end below D; the gap from D to the index is implied
            pay=comp(np.array(fr,'<i8').tobytes(),8) if fr else b''
            P+=(want-(s.H+P+len(idx)+len(pay)+FT+len(trailer)))%4096
            T=idx+pay+MAGIC+struct.pack('<IIq',len(fr),len(pay),D)+s.bind(P,idx,pay,D)+trailer
            cb=P; flen=s.H+P+len(T)
        for a,l in s.used()+[(s.cb,end-s.cb)]: assert a+l<=P or P+len(T)<=a,(a,l,P,len(T),'index hits present version')
        far=max([p+len(d) for p,d in writes]+[B+P+len(T)])-s.base; pre=[]
        size=os.fstat(s.fd).st_size-s.base
        if s.cap is None and size>s.flen: s.trunc(s.base+s.flen); size=s.flen   # what a killed edit left behind
        if s.cap is None and far>s.flen: pre=[(s.base+s.flen,marker(s.flen,max(far,size))),(s.base+max(far,size),None)]
        tail=max(far,size) if s.cap is None else s.cap
        if flen<tail: T+=marker(flen,tail)
        assert s.cap is None or far<=s.cap and (flen==s.cap or flen+MK<=s.cap)
        if s.cap is None and flen<tail<flen+MK: pre[1:]=[(s.base+flen+MK,None)]; T=T[:-MK]+marker(flen,flen+MK)
        writes.append((B+P,T))
        h=bytearray(s.h); struct.pack_into('>q',h,16,flen); struct.pack_into('>q',h,30,nb); struct.pack_into('>q',h,39,cb)
        for p,d in pre+writes:
            if d is None: s.trunc(max(p,os.fstat(s.fd).st_size))
            else: s.w(p,d)
        s.w(s.base+16,h[16:47])          # the switch
        if s.cap is None and os.fstat(s.fd).st_size>s.base+flen: s.trunc(s.base+flen)
        s.h,s.flen,s.nb,s.cb,s.n,s.off,s.trailer,s.idx,s.D,s.free=h,flen,nb,cb,n,newoff,trailer,idx,D,fr+([(D,cb-D)] if n and cb>D else [])
        s.written=sum(len(d) for _,d in writes)+31
    def used(s):  # debugging only
        return s._used if s.debug else []
    debug=False
    def load_used(s): s._used=[(int(o),s.clen(int(o))) for o in s.off if o>=0]
    def op(s,k,i=0,cid=0,trailer=None):
        if s.debug: s.load_used()
        c=comp(gen(cid,s.cs),4) if k in'uia' else None
        if k=='u': o=int(s.off[i]); s.commit(s.off,c,i,[(o,s.clen(o))] if o>=0 else [])
        if k=='i': s.commit(np.insert(s.off,i,0),c,i,nb=s.nb+s.cs)
        if k=='a': s.commit(np.append(s.off,0).astype('<i8'),c,s.n,nb=s.nb+s.cs)
        if k=='d':
            o=int(s.off[i]); f=[(o,s.clen(o))] if o>=0 else []
            if s.n==1 and o>=0 and o<len(s.trailer):   # the empty frame needs its trailer at the start
                raw=os.pread(s.fd,f[0][1],s.base+s.H+o); s.commit(s.off,raw,0,f)
                if s.debug: s.load_used()
                o=int(s.off[0]); f=[(o,s.clen(o))]
            s.commit(np.delete(s.off,i),freed=f,nb=s.nb-s.cs)
        if k=='r': s.commit(np.roll(s.off,-1))
        if k=='v': s.commit(s.off,trailer=trailer)
    def close(s): os.close(s.fd)
def trailer(vm):
    if not vm: b=b'\x94\x01\x93\xcd\x00\x00\xde\x00\x00\xdc\x00\x00'; b=b[:3]+b'\xcd'+struct.pack('>H',3+3)+b[6:]
    else:
        c=comp(vm.encode(),1); m=b'\xde\x00\x01\xa2vm\xd2'; hd=b'\x94\x01\x93\xcd'+struct.pack('>H',3+3+3+5)+m
        pos=len(hd)+4+3; b=hd+struct.pack('>i',pos)+b'\xdc\x00\x01\xc6'+struct.pack('>I',len(c))+c
    return b+b'\xce'+struct.pack('>I',len(b)+23)+b'\xd8\x00'+b'\0'*16
def rdm(p):
    t=open(p).read().split(); return int(t[0]),t[2],[int(x) for x in t[3:]]
def wrm(p,cs,vm,ids): open(p,'w').write('%d %d %s\n'%(cs,len(ids),vm)+''.join('%d\n'%i for i in ids))
def apply(f,ids,vm,k,i,cid,nvm):
    if k=='v': f.op('v',trailer=trailer(nvm)); return ids,nvm
    f.op(k,i,cid)
    if k=='u': ids=ids[:i]+[cid]+ids[i+1:]
    if k=='i': ids=ids[:i]+[cid]+ids[i:]
    if k=='a': ids=ids+[cid]
    if k=='d': ids=ids[:i]+ids[i+1:]
    if k=='r': ids=ids[1:]+ids[:1]
    return ids,vm
