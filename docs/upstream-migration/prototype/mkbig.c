// a contiguous frame of n stored (not compressed) chunks of cs bytes whose data are holes; header from a C-made file
#include "blosc2.h"
#include <stdio.h>
#include <stdlib.h>
#include <fcntl.h>
#include <unistd.h>
#include "gen.h"
int main(int ac,char**av){ blosc2_init(); const char*p=av[1];int64_t n=atoll(av[3]);int cs=atoi(av[4]);
 blosc2_cparams cp=BLOSC2_CPARAMS_DEFAULTS;cp.typesize=4;cp.clevel=0;blosc2_context*x=blosc2_create_cctx(cp);
 uint8_t*a=malloc(cs),*c=malloc(cs+32);
 blosc2_cparams c2=BLOSC2_CPARAMS_DEFAULTS;c2.typesize=4;blosc2_storage st={.contiguous=true,.urlpath=(char*)p,.cparams=&c2};
 remove(p);blosc2_schunk*s=blosc2_schunk_new(&st);
 gen((1ll<<60)+0,a,cs);a[100]=1;a[cs-1]=1;for(int i=0;i<cs;i++)a[i]=mix(i);int r=blosc2_compress_ctx(x,a,cs,c,cs+32);if(r!=cs+32){printf("r %d\n",r);return 1;}
 if(blosc2_schunk_append_chunk(s,c,true)<0)return 1; blosc2_schunk_free(s);
 int fd=open(p,O_RDWR);uint8_t h[200];pread(fd,h,200,0);int H=h[11]<<24|h[12]<<16|h[13]<<8|h[14];
 uint8_t tr[35];int64_t L=lseek(fd,0,SEEK_END);pread(fd,tr,35,L-35);ftruncate(fd,H);
 int64_t*o=malloc(8*n);FILE*m=fopen(av[2],"w");fprintf(m,"%d %ld -\n",cs,n);
 for(int64_t i=0;i<n;i++){o[i]=i*(cs+32ll);uint8_t w[40];memcpy(w,c,32);int64_t id=(1ll<<60)+i;memcpy(w+32,&id,8);if(pwrite(fd,w,40,H+o[i])!=40)return 2;fprintf(m,"%ld\n",id);}
 fclose(m);cp.clevel=5;cp.typesize=8;cp.nthreads=4;x=blosc2_create_cctx(cp);uint8_t*ic=malloc(8*n+32);int il=blosc2_compress_ctx(x,o,8*n,ic,8*n+32);
 int64_t cb=n*(cs+32ll),nb=n*(int64_t)cs,fl=H+cb+il+35;pwrite(fd,ic,il,H+cb);pwrite(fd,tr,35,H+cb+il);
 for(int i=0;i<8;i++){h[16+i]=fl>>(56-8*i);h[30+i]=nb>>(56-8*i);h[39+i]=cb>>(56-8*i);}
 pwrite(fd,h,H,0);printf("len %ld index %d\n",fl,il);return 0;}
