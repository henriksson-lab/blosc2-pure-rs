# 1M chunks with random gaps between them: worst case for index and free list
from proto import *; import sys,time
P='data/gap.b2f'; n=1000000; cs=65536
os.system(f'./mkbig data/g0.b2f data/gap.m 2 {cs}')
d=open('data/g0.b2f','rb').read(); H=struct.unpack('>i',d[11:15])[0]; hc=d[H:H+32]; tr=d[-35:]
rng=np.random.default_rng(1); st=np.concatenate([[0],np.cumsum(cs+32+rng.integers(8,1_900_000,n-1))]).astype('<i8')
fd=os.open(P,os.O_RDWR|os.O_CREAT|os.O_TRUNC)
for i,o in enumerate(st.tolist()): os.pwrite(fd,hc+struct.pack('<q',(1<<60)+i),H+o)
cb=int(st[-1])+cs+32; idx=comp(st.tobytes(),8); L=H+cb+len(idx)+35
os.pwrite(fd,idx+tr,H+cb); h=bytearray(d[:H]); struct.pack_into('>q',h,16,L); struct.pack_into('>q',h,30,n*cs); struct.pack_into('>q',h,39,cb); os.pwrite(fd,h,0)
wrm('data/gap.m',cs,'-',[(1<<60)+i for i in range(n)]); print('index',len(idx),'frame',L)
