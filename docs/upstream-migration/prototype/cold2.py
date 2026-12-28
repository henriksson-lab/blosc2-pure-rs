import os,time,random
from concurrent.futures import ThreadPoolExecutor as T
P='data/cold.bin'; fd=os.open(P,os.O_RDWR|os.O_CREAT|os.O_TRUNC); n=3000; step=350*2**20
order=list(range(n)); random.Random(1).shuffle(order)   # written in random order, so that neighbours in the file are not neighbours on the disk
for i in order: os.pwrite(fd,b'x'*4096,i*step)
os.fsync(fd); os.posix_fadvise(fd,0,0,os.POSIX_FADV_DONTNEED); os.posix_fadvise(fd,0,0,os.POSIX_FADV_RANDOM)
t=time.time(); 
for i in range(600): os.pread(fd,32,i*step)
a=(time.time()-t)/600
t=time.time()
with T(32) as p: list(p.map(lambda i: os.pread(fd,32,i*step),range(600,3000)))
b=(time.time()-t)/2400
print('cold header reads: one after the other %.2f ms each = %.1f h per million; 32 at once %.2f ms = %.1f h'%(a*1e3,a*1e6/3600,b*1e3,b*1e6/3600)); os.ftruncate(fd,0)
