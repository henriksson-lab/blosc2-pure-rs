// what a lost list of gaps costs: after a warm-up all gaps are forgotten before every edit; they are found again from freed neighbours and
// by reading up to K chunk headers per edit, largest distance to the next chunk first
#include <map>
#include <set>
#include <vector>
#include <random>
#include <cstdio>
#include <cstdlib>
using namespace std; typedef long long ll;
int main(int c,char**v){int n=atoi(v[1]);int K=atoi(v[2]);bool logn=v[3][0]=='l';ll warm=10*n,ops=13*n;mt19937_64 g(1);
 auto size=[&]{double r=logn?lognormal_distribution<>(-.5,1)(g):uniform_real_distribution<>(.1,1.9)(g);return (ll)max(1000.,r*1e6);};
 map<ll,ll> live;vector<ll> at(n);map<ll,int> who;ll top=0;for(int i=0;i<n;i++){ll s=size();live[top]=s;at[i]=top;who[top]=i;top+=s;}
 map<ll,ll> kn;set<pair<ll,ll>> ks;auto kadd=[&](ll p,ll l){if(l>0){kn[p]=l;ks.insert({l,p});}};auto kdel=[&](ll p){auto i=kn.find(p);if(i!=kn.end()){ks.erase({i->second,p});kn.erase(i);}};
 set<pair<ll,ll>> span;map<ll,ll> spanof;ll total=0,heads=0;for(auto&x:live)total+=x.second;
 auto unspan=[&](ll a){auto i=spanof.find(a);if(i!=spanof.end()){span.erase({i->second,a});spanof.erase(i);}};
 for(ll o=1;o<=ops;o++){
  if(o>warm){spanof.clear();span.clear();kn.clear();ks.clear();for(auto i=live.begin();i!=live.end();++i){auto j=next(i);if(j!=live.end()){spanof[i->first]=j->first-i->first;span.insert({j->first-i->first,i->first});}}}
  ll s=size();int i=g()%n;ll old=at[i];
  auto fit=ks.lower_bound({s,-1}); for(int k=0;k<K&&fit==ks.end()&&!span.empty();k++){auto q=*span.rbegin();if(q.first<s+32)break;ll a=q.second;unspan(a);heads++;auto it=live.find(a);if(it==live.end())continue;ll e=a+it->second;auto nx=next(it);if(nx!=live.end()&&nx->first>e){kdel(e);kadd(e,nx->first-e);}fit=ks.lower_bound({s,-1});}
  ll p; if(fit!=ks.end()){p=fit->second;ll l=fit->first;kdel(p);kadd(p+s,l-s);}else p=prev(live.end())->first+prev(live.end())->second;
  live[p]=s;total+=s;who[p]=i;at[i]=p;
  // free the old one, with all space up to its neighbours
  auto it=live.find(old);total-=it->second;unspan(old);ll pe=it==live.begin()?0:prev(it)->first+prev(it)->second;auto nx=next(it);bool last=nx==live.end();ll ne=last?0:nx->first;
  if(it!=live.begin())unspan(prev(it)->first);
  auto k=kn.lower_bound(pe);while(k!=kn.end()&&(last||k->first<ne)){ll a=k->first;++k;kdel(a);}
  live.erase(it);if(!last)kadd(pe,ne-pe);
  if(o==warm||o==warm+n/10||o==warm+n||o==warm+3*n||o==ops){ll e=prev(live.end())->first+prev(live.end())->second;printf(" %+.1fx: %.1f%%",double(o-warm)/n,100.*(e-total)/total);}
 }
 printf("  headers read %lld (%.2f/chunk)\n",heads,double(heads)/n);}
