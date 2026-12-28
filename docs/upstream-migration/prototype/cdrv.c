#include "blosc2.h"
#include <stdio.h>
#include <stdlib.h>
#include <inttypes.h>
#include <unistd.h>
#include <sys/resource.h>
#include <time.h>
#include "gen.h"
#define DIE(...) do{fprintf(stderr,"FAIL " __VA_ARGS__);fprintf(stderr,"\n");exit(2);}while(0)
static int32_t CS; static int64_t ids[4000000]; static int64_t n; static char vm[4096]; static int32_t vmlen;
static void rdmodel(const char*p){FILE*f=fopen(p,"r"); if(!f)DIE("model %s",p); int c=fscanf(f,"%d %" SCNd64 " %4000s",&CS,&n,vm);(void)c; vmlen=strcmp(vm,"-")?strlen(vm):0; for(int64_t i=0;i<n;i++)if(fscanf(f,"%" SCNd64,ids+i)!=1)DIE("model short"); fclose(f);}
static void wrmodel(const char*p){FILE*f=fopen(p,"w"); fprintf(f,"%d %" PRId64 " %s\n",CS,n,vmlen?vm:"-"); for(int64_t i=0;i<n;i++)fprintf(f,"%" PRId64 "\n",ids[i]); fclose(f);}
static double now(){struct timespec t;clock_gettime(CLOCK_MONOTONIC,&t);return t.tv_sec+t.tv_nsec*1e-9;}
static void check1(blosc2_schunk*s,int64_t i,uint8_t*a,uint8_t*b){
  gen(ids[i],a,CS);
  int r=blosc2_schunk_decompress_chunk(s,i,b,CS); if(r!=CS||memcmp(a,b,CS))DIE("chunk %" PRId64 " id %" PRId64 " rc %d",i,ids[i],r);
  uint8_t*c;bool nf;
  r=blosc2_schunk_get_chunk(s,i,&c,&nf); if(r<0)DIE("get_chunk %" PRId64,i);
  int r2=blosc2_decompress_ctx(s->dctx,c,r,b,CS); if(r2!=CS||memcmp(a,b,CS))DIE("get_chunk content %" PRId64,i); if(nf)free(c);
}
static void verify(blosc2_schunk*s,int64_t step){
  if(s->nchunks!=n)DIE("nchunks %" PRId64 " want %" PRId64,s->nchunks,n);
  if(s->nbytes!=n*CS)DIE("nbytes");
  uint8_t*a=malloc(CS),*b=malloc(CS); for(int64_t i=0;i<n;i+=step)check1(s,i,a,b); free(a);free(b);
  int ex=blosc2_vlmeta_exists(s,"vm"); if((ex>=0)!=(vmlen>0))DIE("vlmeta exists %d want %d",ex,vmlen);
  if(vmlen){uint8_t*c;int32_t l; if(blosc2_vlmeta_get(s,"vm",&c,&l)<0||l!=vmlen||memcmp(c,vm,l))DIE("vlmeta");free(c);}
}
static uint8_t* mk(int64_t id){uint8_t*a=malloc(CS),*c=malloc(CS+32);gen(id,a,CS);blosc2_cparams p=BLOSC2_CPARAMS_DEFAULTS;p.typesize=4;blosc2_context*x=blosc2_create_cctx(p);int r=blosc2_compress_ctx(x,a,CS,c,CS+32);if(r<=0)DIE("compress %d",r);blosc2_free_ctx(x);free(a);return c;}
static void io(const char*w){FILE*f=fopen("/proc/self/io","r");char l[200];while(fgets(l,200,f))if(!strncmp(l,"rchar",5)||!strncmp(l,"wchar",5)||!strncmp(l,"syscr",5)){l[strcspn(l,"\n")]=0;printf("%s ",l);}fclose(f);struct rusage u;getrusage(RUSAGE_SELF,&u);printf("maxrss %ldKB [%s]\n",u.ru_maxrss,w);}
int main(int ac,char**av){
  blosc2_init(); const char*cmd=av[1],*path=av[2]; int64_t off=atoll(av[3]); const char*model=av[4];
  if(!strcmp(cmd,"create")){ // create path off model n cs
    n=atoll(av[5]);CS=atoi(av[6]);blosc2_cparams p=BLOSC2_CPARAMS_DEFAULTS;p.typesize=4;blosc2_storage st={.contiguous=true,.urlpath=(char*)path,.cparams=&p};
    remove(path);blosc2_schunk*s=blosc2_schunk_new(&st);blosc2_meta_add(s,"mymeta",(uint8_t*)"0123456789",10);
    for(int64_t i=0;i<n;i++){ids[i]=i+1;uint8_t*c=mk(ids[i]);if(blosc2_schunk_append_chunk(s,c,true)<0)DIE("append");free(c);}
    vmlen=0;blosc2_schunk_free(s);wrmodel(model);return 0;}
  rdmodel(model);
  double t=now();
  blosc2_schunk*s=blosc2_schunk_open_offset(path,off); for(int k=0;!s&&k<50&&!strcmp(cmd,"hammer");k++){usleep(1000);s=blosc2_schunk_open_offset(path,off);} if(!s)DIE("open %s",path);
  if(!strcmp(cmd,"verify")){int64_t step=ac>5?atoll(av[5]):1;if(step>1){printf("open %.4fs ",now()-t);io("open");}verify(s,step);
    if(step==1){ blosc2_storage st={.contiguous=false}; blosc2_schunk*c=blosc2_schunk_copy(s,&st); if(!c)DIE("copy"); verify(c,1); blosc2_schunk_free(c);
      // whole frame as buffer
      FILE*f=fopen(path,"rb");fseek(f,0,2);long L=ftell(f)-off;uint8_t*B=malloc(L);fseek(f,off,0);if(fread(B,1,L,f)!=(size_t)L)DIE("read");fclose(f);
      uint64_t fl=0;for(int i=0;i<8;i++)fl=fl<<8|B[16+i];
      blosc2_schunk*m=blosc2_schunk_from_buffer(B,fl,true); if(!m)DIE("from_buffer"); verify(m,1); blosc2_schunk_free(m);free(B);}
    blosc2_schunk_free(s);return 0;}
  if(!strcmp(cmd,"edit")){ // edit path off model seed nops kinds(u,i,d,a,r,v,b,e)
    uint64_t rs=atoll(av[5]);int nops=atoi(av[6]);const char*k=av[7];int kl=strlen(k);int64_t next=1000000000ll*(int64_t)(rs%1000+1);bool in=false;
    for(int o=0;o<nops;o++){rs=mix(rs);char c=k[rs%kl];uint64_t r=mix(rs^7);int64_t id=next++;int64_t rc=0;
      if((c=='u'||c=='d'||c=='r'||c=='s')&&n<2)c='a';
      if(c=='u'){int64_t i=r%n;uint8_t*x=mk(id);rc=blosc2_schunk_update_chunk(s,i,x,true);free(x);ids[i]=id;}
      if(c=='s'){int64_t i=r%n;uint8_t*x=mk(ids[i]);rc=blosc2_schunk_update_chunk(s,i,x,true);free(x);}
      if(c=='i'){int64_t i=r%(n+1);uint8_t*x=mk(id);rc=blosc2_schunk_insert_chunk(s,i,x,true);free(x);memmove(ids+i+1,ids+i,(n-i)*8);ids[i]=id;n++;}
      if(c=='a'){uint8_t*x=mk(id);rc=blosc2_schunk_append_chunk(s,x,true);free(x);ids[n++]=id;}
      if(c=='d'){int64_t i=r%n;rc=blosc2_schunk_delete_chunk(s,i);memmove(ids+i,ids+i+1,(n-i-1)*8);n--;}
      if(c=='r'){int64_t*or=malloc(n*8),*t2=malloc(n*8);for(int64_t i=0;i<n;i++)or[i]=(i+1+r%(n-1))%n;rc=blosc2_schunk_reorder_offsets(s,or);for(int64_t i=0;i<n;i++)t2[i]=ids[or[i]];memcpy(ids,t2,n*8);free(or);free(t2);}
      if(c=='v'){vmlen=1+r%300;for(int i=0;i<vmlen;i++)vm[i]='a'+(r+i)%26;vm[vmlen]=0;rc=blosc2_vlmeta_exists(s,"vm")>=0?blosc2_vlmeta_update(s,"vm",(uint8_t*)vm,vmlen,NULL):blosc2_vlmeta_add(s,"vm",(uint8_t*)vm,vmlen,NULL);}
#ifdef NEWC
      if(c=='b'){if(!in){rc=blosc2_schunk_begin_updates(s);in=true;}else{rc=blosc2_schunk_end_updates(s);in=false;}}
#endif
      if(rc<0)DIE("op %c rc %" PRId64,c,rc);
      if(ac>8)verify(s,1);
    }
#ifdef NEWC
    if(in&&blosc2_schunk_end_updates(s)<0)DIE("end_updates");
#endif
    verify(s,1);blosc2_schunk_free(s);wrmodel(model);return 0;}
  if(!strcmp(cmd,"hammer")){ // hammer path off model seconds [reopen]: read while others write
    double T=atof(av[5]);bool re=ac>6;long ok=0,err=0,bad=0,stale=0;uint64_t rs=getpid();uint8_t*a=malloc(CS),*b=malloc(CS);double t0=now();
    while(now()-t0<T){rs=mix(rs);if(re){if(s)blosc2_schunk_free(s);s=blosc2_schunk_open_offset(path,off);if(!s){err++;s=blosc2_schunk_open_offset(path,off);if(!s)continue;}}
      if(s->nchunks<1)continue;int64_t i=rs%s->nchunks;int r=blosc2_schunk_decompress_chunk(s,i,b,CS);if(r!=CS){err++;continue;}
      int64_t id;memcpy(&id,b,8);bool z=true;for(int k=0;k<CS;k++)if(b[k]){z=false;break;} if(z){ok++;continue;}
      bool rep=true;for(int k=4;k+4<=CS;k+=4)if(memcmp(b,b+k,4)){rep=false;break;} if(rep){ok++;continue;}
      gen(id,a,CS);if(memcmp(a,b,CS))bad++;else ok++;}
    printf("reads right %ld, errors %ld, wrong data without an error %ld\n",ok,err,bad);return 0;}
  if(!strcmp(cmd,"one")){ // one path off model kind idx id : timed single op, sampled check
    char c=av[5][0];int64_t i=atoll(av[6]),id=atoll(av[7]);printf("open %.3fs ",now()-t);io("open");t=now();int64_t rc=-99;uint8_t*x=mk(id);
    if(c=='u'){rc=blosc2_schunk_update_chunk(s,i,x,true);ids[i]=id;}
#ifdef NEWC
    if(c=='B'){blosc2_schunk_begin_updates(s);rc=blosc2_schunk_update_chunk(s,i,x,true);ids[i]=id;printf("begin+update rc %ld %.3fs ",(long)rc,now()-t);io("update");fflush(stdout);rc=blosc2_schunk_end_updates(s);}
#endif
    if(c=='s'){free(x);x=mk(ids[i]);rc=blosc2_schunk_update_chunk(s,i,x,true);}
    if(c=='i'){rc=blosc2_schunk_insert_chunk(s,i,x,true);memmove(ids+i+1,ids+i,(n-i)*8);ids[i]=id;n++;}
    if(c=='a'){rc=blosc2_schunk_append_chunk(s,x,true);ids[n++]=id;}
    if(c=='d'){rc=blosc2_schunk_delete_chunk(s,i);memmove(ids+i,ids+i+1,(n-i-1)*8);n--;}
    if(c=='g'){uint8_t*a=malloc(CS),*b=malloc(CS);check1(s,i,a,b);rc=0;}
    printf("%c rc %" PRId64 " %.3fs ",c,rc,now()-t);io("op");if(rc<0)return 3;blosc2_schunk_free(s);wrmodel(model);return 0;}
  return 1;}
