// space use under long editing; space freed by a change is only used by later changes; the index is moved at each change
#include <map>
#include <set>
#include <vector>
#include <random>
#include <cstdio>
#include <cstring>
#include <algorithm>
#include <cmath>
#include <chrono>
using namespace std; typedef long long ll;
struct Free{ map<ll,ll> a; set<pair<ll,ll>> s; ll total=0;
 void add(ll p,ll l){ if(l<=0)return; auto n=a.lower_bound(p); if(n!=a.end()&&p+l==n->first){l+=n->second;del(n++);} n=a.lower_bound(p); if(n!=a.begin()){auto q=prev(n);if(q->first+q->second==p){p=q->first;l+=q->second;del(q);}} a[p]=l;s.insert({l,p});total+=l;}
 void del(map<ll,ll>::iterator i){s.erase({i->second,i->first});total-=i->second;a.erase(i);}
 void take(ll p,ll l){auto i=prev(a.upper_bound(p));ll x=i->first,n=i->second;del(i);add(x,p-x);add(p+l,x+n-p-l);} };
int main(int c,char**v){ int n=atoi(v[1]);ll ops=atoll(v[2]);string dist=v[3],pol=v[4],mix=v[5];ll al=atoll(v[6]);double idxper=atof(v[7]);
 mt19937_64 g(1);auto size=[&](double m)->ll{double r; if(dist=="same5")r=normal_distribution<>(1,.05)(g);else if(dist=="var20")r=normal_distribution<>(1,.2)(g);else if(dist=="wide")r=uniform_real_distribution<>(.1,1.9)(g);else if(dist=="logn")r=lognormal_distribution<>(-.5,1)(g);else r=(g()%2?.2:1.8)*normal_distribution<>(1,.05)(g);
   ll x=max(1000.,r*m);return (x+al-1)/al*al;};
 double M=1e6; vector<pair<ll,ll>>ch;Free f;ll top=0;for(int i=0;i<n;i++){ll s=size(M);ch.push_back({top,s});top+=s;}
 ll INF=1LL<<60; f.add(top,INF); ll ip=top,il=max(100.,n*idxper); f.take(ip,il); ll live=0;for(auto&x:ch)live+=x.second; ll wmax=0,curD=top; double maxu=0; ll last=n; ll biggest=0;
 auto t0=chrono::steady_clock::now(); ll scanned=0;
 for(ll o=1;o<=ops;o++){ int k= mix=="u"?0:(g()%10<6?0:(g()%2?1:2)); if(ch.size()<10)k=1; if(mix=="sweep")k=0;
  pair<ll,ll> old={-1,0}; size_t i=mix=="sweep"?(o%ch.size()):g()%ch.size();
  if(k==0||k==2)old=ch[i];
  if(k<2){ ll s=size(M);biggest=max(biggest,s);ll p; if(pol=="best"){p=f.s.lower_bound({s,-1})->second;} else if(pol=="best+"){auto it=f.s.lower_bound({s,-1});ll q=-1;while(it!=f.s.end()){if(it->second<curD){q=it->second;break;}++it;} p=q>=0?q:f.a.lower_bound(curD)->second>=s?f.a.lower_bound(curD)->first:ip+il;} else {auto it=f.a.begin();while(it->second<s){++it;scanned++;}p=it->first;} f.take(p,s); live+=s; if(k==0)ch[i]={p,s};else ch.push_back({p,s}); }
  else {ch[i]=ch.back();ch.pop_back();}
  if(old.first>=0)live-=old.second;
  // index: above all live chunks; the last free run below infinity starts at the end of data
  ll niL=max(100.,ch.size()*idxper); 
  // end of live data once this version is the present one
  Free*F=&f; ll D; { // free runs + old chunk + old index, seen from the top
    ll e=INF*2; auto it=f.a.end(); vector<pair<ll,ll>> ex={{ip,il}}; if(old.first>=0)ex.push_back(old); D=prev(it)->first; bool ch2=true; while(ch2){ch2=false; for(auto&x:ex)if(x.first+x.second==D){D=x.first;ch2=true;} auto q=f.a.lower_bound(D); if(q!=f.a.begin()){q=prev(q);if(q->first+q->second==D){D=q->first;ch2=true;}}} }
  ll R=2*biggest; ll want=D+R; auto it=f.a.upper_bound(want); if(it!=f.a.begin())--it; ll np; for(;;++it){ll a=max(it->first,want);if(it->first+it->second-a>=niL){np=a;break;}}
  f.take(np,niL); f.add(ip,il); if(old.first>=0)f.add(old.first,old.second); ip=np;il=niL;curD=D;
  ll end=ip+il; double u=double(end-live-il)/live; maxu=max(maxu,u);
  if(o==n||o==3*n||o==10*n||o==ops)printf("  %5.0fx edits: unused %5.1f%%  gaps/chunks %.2f\n",double(o)/n,100*u,double(f.a.size())/ch.size());
 }
 printf("  max unused %.1f%%  %.2f us/edit\n",100*maxu,chrono::duration<double>(chrono::steady_clock::now()-t0).count()*1e6/ops);}
