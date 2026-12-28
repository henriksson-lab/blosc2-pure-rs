// Made the chunks of C-Blosc2 in this directory, for tests/old_chunks.rs. The Rust file was
// made in the same way with this crate at 372328d. usage: make <file>
#include "blosc2.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
static uint8_t data[6000], dest[20000]; static FILE*f; static int count;
static void put(int kind,int len){ if(len<=0){fprintf(stderr,"chunk %d failed: %d\n",count,len);exit(1);} uint8_t k=kind; uint32_t n=len; fwrite(&k,1,1,f); fwrite(&n,4,1,f); fwrite(dest,1,len,f); count++; }
static void one(int codec,int split,int ts,int bs,int cl,int dict,int f4,int f5,int m5,int vl){
  blosc2_cparams c=BLOSC2_CPARAMS_DEFAULTS; c.compcode=codec;c.splitmode=split;c.typesize=ts;c.blocksize=bs;c.clevel=cl;c.use_dict=dict;
  c.filters[4]=f4;c.filters[5]=f5;c.filters_meta[5]=m5;
  blosc2_context*x=blosc2_create_cctx(c); int r;
  if(vl){ const void*s[10];int32_t n[10]; int p=0; for(int i=0;i<10;i++){n[i]=i<9?600+i*4:6000-p; s[i]=data+p;p+=n[i];} r=blosc2_vlcompress_ctx(x,s,n,10,dest,sizeof dest);}
  else r=blosc2_compress_ctx(x,data,6000,dest,6000+BLOSC2_MAX_OVERHEAD);
  blosc2_free_ctx(x); put(0,r);}
int main(int ac,char**av){ blosc2_init(); f=fopen(av[1],"wb"); for(int i=0;i<1500;i++){uint32_t v=i/50*3+(i%97==0); for(int b=0;b<4;b++)data[4*i+b]=v>>(8*b);}
 int codecs[]={0,1,2,4,5}, fs[][3]={{0,0,0},{0,1,0},{0,2,0},{0,3,0},{3,1,0},{1,35,4}};
 for(int c=0;c<5;c++)for(int k=0;k<6;k++)for(int s=1;s<=2;s++) one(codecs[c],s,4,2048,5,0,fs[k][0],fs[k][1],fs[k][2],0);
 int ts[]={1,3,8,16,255}; for(int c=0;c<5;c+=4)for(int t=0;t<5;t++)for(int k=1;k<=2;k++) one(codecs[c],4,ts[t],0,9,0,0,k,0,0);
 int d[]={1,2,5}; for(int c=0;c<3;c++){ one(d[c],2,4,1024,5,1,0,1,0,0); one(d[c],2,4,0,5,0,0,1,0,1); one(d[c],2,4,0,5,1,0,1,0,1);}
 one(0,4,300,3000,5,0,0,1,0,0); one(0,4,300,3000,0,0,0,1,0,0); one(1,4,4,0,0,0,0,1,0,0);
 blosc2_cparams c=BLOSC2_CPARAMS_DEFAULTS;c.typesize=4;c.blocksize=2048; uint32_t v=0x01020304;
 put(1,blosc2_chunk_zeros(c,6000,dest,sizeof dest)); put(2,blosc2_chunk_repeatval(c,6000,dest,sizeof dest,&v)); put(3,blosc2_chunk_nans(c,6000,dest,sizeof dest));
 setenv("BLOSC_BLOSC1_COMPAT","1",1); const char*n[]={"blosclz","lz4","zlib","zstd"};
 for(int i=0;i<4;i++)for(int k=0;k<3;k++){ blosc1_set_compressor(n[i]); put(0,blosc1_compress(5,k,4,6000,data,dest,6000+BLOSC2_MAX_OVERHEAD)); }
 fclose(f); fprintf(stderr,"%s: %d chunks\n",blosc2_get_version_string(),count); blosc2_destroy(); return 0;}
