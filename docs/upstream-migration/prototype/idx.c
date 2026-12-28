#include "blosc2.h"
#include <stdio.h>
#include <stdlib.h>
#include <time.h>
#include "gen.h"
static double now(){struct timespec t;clock_gettime(CLOCK_MONOTONIC,&t);return t.tv_sec+t.tv_nsec*1e-9;}
static int cmp(const void*a,const void*b){int64_t x=*(int64_t*)a,y=*(int64_t*)b;return (x>y)-(x<y);}
int main(){blosc2_init();int64_t n=1000000;int64_t*o=malloc(8*n),*b=malloc(8*n);uint8_t*c=malloc(8*n+32);
 for(int kind=0;kind<4;kind++){int64_t p=0;for(int64_t i=0;i<n;i++){o[i]=p;uint64_t r=mix(i);p+=kind==0?1048608:kind==1?300000+r%700000:kind==2?900000+r%20000:300000+r%700000;}
  if(kind==3)for(int64_t i=n-1;i>0;i--){int64_t j=mix(i*7)%(i+1),t=o[i];o[i]=o[j];o[j]=t;}
  for(int nt=1;nt<=4;nt+=3){blosc2_cparams q=BLOSC2_CPARAMS_DEFAULTS;q.splitmode=BLOSC_NEVER_SPLIT;q.typesize=8;q.blocksize=16384;q.nthreads=nt;q.compcode=BLOSC_BLOSCLZ;
   blosc2_context*x=blosc2_create_cctx(q);blosc2_dparams dp=BLOSC2_DPARAMS_DEFAULTS;dp.nthreads=nt;blosc2_context*d=blosc2_create_dctx(dp);blosc2_compress_ctx(x,o,8*n,c,8*n+32);
   double t=now();int r=0;for(int k=0;k<20;k++)r=blosc2_compress_ctx(x,o,8*n,c,8*n+32);double tc=(now()-t)/20;t=now();for(int k=0;k<20;k++)blosc2_decompress_ctx(d,c,r,b,8*n);double td=(now()-t)/20;
   t=now();memcpy(b,o,8*n);qsort(b,n,8,cmp);double ts=now()-t;
   printf("%s threads %d: %d bytes, compress %.2f ms, decompress %.2f ms, sort %.1f ms\n",(char*[]){"equal sizes","sizes 0.3-1.0 MB","sizes 0.90-0.92 MB","0.3-1.0 MB, order shuffled"}[kind],nt,r,tc*1e3,td*1e3,ts*1e3);}}}
