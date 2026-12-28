//! Random edits by several handles that do not know each other, like processes, with
//! snapshots, failing writes, kills and other data around the frame. Written by a reviewer
//! independently of the other tests.
#![allow(dead_code)]

use blosc2_pure_rs::compress::{self, CParams, DParams};
use blosc2_pure_rs::schunk::frame_file::*;
use blosc2_pure_rs::schunk::{Metalayer, Schunk};
use std::borrow::Cow;
use std::io;
use std::sync::{Arc, Mutex};

pub struct R(pub u64);
impl R {
    pub fn n(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let x = self.0;
        ((x >> 22) ^ x) >> (22 + (x >> 61)) & 0xffff_ffff
    }
    pub fn b(&mut self, n: usize) -> usize {
        (self.n() % n.max(1) as u64) as usize
    }
    pub fn p(&mut self, pc: usize) -> bool {
        self.b(100) < pc
    }
}
#[derive(Clone, Debug)]
pub enum Op {
    W(u64, Vec<u8>),
    S(u64),
    Y,
    R(Vec<u8>),
}
#[derive(Default, Debug)]
pub struct Ctl {
    log: Vec<Op>,
    logging: bool,
    fail_at: Option<usize>,
    fails: usize,
    short: usize,
    nocut: bool,
    norepl: bool,
    pub wr: u64,
    rd: u64,
}
type F = Arc<Mutex<Vec<u8>>>;
#[derive(Clone, Debug)]
pub struct Mem {
    f: F,
    name: Arc<Mutex<F>>,
    pub c: Arc<Mutex<Ctl>>,
}
fn ap(f: &mut Vec<u8>, op: &Op, k: usize) {
    match op {
        Op::W(p, d) => {
            let d = &d[..k.min(d.len())];
            let e = *p as usize + d.len();
            if d.is_empty() {
                return;
            }
            if f.len() < e {
                f.resize(e, 0)
            }
            f[*p as usize..e].copy_from_slice(d)
        }
        Op::S(n) => f.resize(*n as usize, 0),
        Op::Y => {}
        Op::R(c) => *f = c.clone(),
    }
}
impl Mem {
    pub fn new(v: Vec<u8>) -> Self {
        let f = Arc::new(Mutex::new(v));
        Mem {
            name: Arc::new(Mutex::new(f.clone())),
            f,
            c: Arc::default(),
        }
    }
    pub fn now(&self) -> Vec<u8> {
        self.name.lock().unwrap().lock().unwrap().clone()
    }
    pub fn fresh(&self) -> Self {
        Mem {
            f: self.name.lock().unwrap().clone(),
            ..self.clone()
        }
    }
    fn ch(&self, op: Op) -> io::Result<()> {
        let mut c = self.c.lock().unwrap();
        let mut f = self.f.lock().unwrap();
        if let Some(n) = c.fail_at {
            if n > 0 {
                c.fail_at = Some(n - 1)
            } else if c.fails > 0 {
                c.fails -= 1;
                if let Op::W(..) = op {
                    ap(&mut f, &op, c.short)
                }
                return Err(io::ErrorKind::StorageFull.into());
            }
        }
        if let Op::W(_, d) = &op {
            c.wr += d.len() as u64
        }
        ap(&mut f, &op, usize::MAX);
        if c.logging {
            c.log.push(op)
        }
        Ok(())
    }
}
impl Storage for Mem {
    fn read_at(&self, b: &mut [u8], p: u64) -> io::Result<()> {
        self.c.lock().unwrap().rd += b.len() as u64;
        let f = self.f.lock().unwrap();
        let s = f
            .get(p as usize..p as usize + b.len())
            .ok_or(io::ErrorKind::UnexpectedEof)?;
        b.copy_from_slice(s);
        Ok(())
    }
    fn write_at(&self, b: &[u8], p: u64) -> io::Result<()> {
        self.ch(Op::W(p, b.to_vec()))
    }
    fn size(&self) -> io::Result<u64> {
        Ok(self.f.lock().unwrap().len() as u64)
    }
    fn set_size(&self, n: u64) -> io::Result<()> {
        if self.c.lock().unwrap().nocut && n < self.size()? {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        self.ch(Op::S(n))
    }
    fn sync(&self) -> io::Result<()> {
        self.ch(Op::Y)
    }
    fn is_current(&self) -> bool {
        Arc::ptr_eq(&self.f, &self.name.lock().unwrap())
    }
    fn reopen(&self) -> io::Result<Self> {
        Ok(self.fresh())
    }
    fn replace(&self, content: &[u8], _s: bool) -> io::Result<Replaced<Self>> {
        {
            let mut c = self.c.lock().unwrap();
            if c.norepl {
                return Err(io::ErrorKind::Unsupported.into());
            }
            if c.logging {
                c.log.push(Op::R(content.to_vec()))
            }
        }
        *self.name.lock().unwrap() = Arc::new(Mutex::new(content.to_vec()));
        Ok(Replaced {
            store: Ok(self.fresh()),
            not_synced: None,
        })
    }
}

#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Kind {
    Reg,
    Var,
    Vl,
}
#[derive(Clone)]
pub struct M {
    pub kind: Kind,
    pub cs: usize,
    pub ts: i32,
    pub ch: Vec<Arc<Vec<u8>>>,
    pub vl: Vec<Metalayer>,
    pub meta: Vec<u8>,
}
pub fn cp(ts: i32, r: &mut R) -> CParams {
    CParams {
        typesize: ts,
        compcode: [0, 1, 2, 4, 5][r.b(5)],
        clevel: r.b(10) as u8,
        ..Default::default()
    }
}
impl M {
    pub fn data(&self, r: &mut R) -> Vec<u8> {
        let t = self.ts as usize;
        let n = match self.kind {
            Kind::Reg => self.cs,
            _ => {
                if r.p(50) {
                    64 + t * r.b(8)
                } else {
                    t * (2 + r.b(self.cs / t))
                }
            }
        };
        let mut d = vec![r.n() as u8; n];
        match r.b(12) {
            0 => d.fill(0),
            1 => {
                let v = r.n();
                for (i, b) in d.iter_mut().enumerate() {
                    *b = (v >> (8 * (i % t % 4))) as u8
                }
            }
            2 if t == 4 => {
                for c in d.chunks_mut(4) {
                    c.copy_from_slice(&f32::NAN.to_le_bytes())
                }
            }
            _ => {
                let k = if r.p(60) { n } else { r.b(n + 1) };
                for b in &mut d[..k] {
                    *b = r.n() as u8
                }
            }
        }
        d
    }
    pub fn chunk(&self, d: &[u8], r: &mut R) -> Vec<u8> {
        let c = cp(self.ts, r);
        if self.kind == Kind::Vl {
            let k = 1 + r.b(d.len() - 1);
            compress::vlcompress(&[&d[..k], &d[k..]], &c).unwrap()
        } else {
            compress::compress_chunk(d, &c).unwrap()
        }
    }
    pub fn frame(&self, r: &mut R) -> Vec<u8> {
        let mut s = Schunk::new(
            CParams {
                typesize: self.ts,
                ..Default::default()
            },
            DParams::default(),
        );
        s.add_metalayer("m1", b"xyz").unwrap();
        s.add_metalayer("meta", &self.meta).unwrap();
        for c in &self.ch {
            s.append_chunk(&self.chunk(c, r)).unwrap();
        }
        s.to_contiguous_frame().unwrap()
    }
    pub fn edit(&mut self, r: &mut R) -> Edit<'static> {
        let mut e = Edit::default();
        let what = r.b(100);
        let n0 = self.ch.len();
        let mx = if r.p(10) { 8 } else { 2 };
        let mut used = vec![false; n0];
        if what < 50 {
            for _ in 0..1 + r.b(mx) {
                let i = r.b(n0);
                if n0 == 0 || used[i] {
                    continue;
                }
                used[i] = true;
                let d = self.data(r);
                e.replaced.push((i, Cow::Owned(self.chunk(&d, r))));
                self.ch[i] = Arc::new(d);
            }
        }
        if (45..65).contains(&what) {
            let mut del = vec![];
            for _ in 0..1 + r.b(mx) {
                let i = r.b(n0);
                if n0 == 0 || used[i] {
                    continue;
                }
                used[i] = true;
                del.push(i)
            }
            if r.p(3) {
                del = (0..n0).filter(|&i| !used[i] || del.contains(&i)).collect();
            }
            e.deleted = del.clone();
            del.sort();
            for i in del.into_iter().rev() {
                self.ch.remove(i);
            }
        }
        if (62..85).contains(&what) || n0 == 0 {
            let k = 1 + r.b(mx);
            let mut pos: Vec<usize> = vec![];
            let len = self.ch.len();
            for _ in 0..k {
                let at = if r.p(50) {
                    len + pos.len()
                } else {
                    r.b(len + 1)
                };
                if pos.last().is_none_or(|&l| at > l) {
                    pos.push(at)
                }
            }
            for at in pos {
                let d = self.data(r);
                e.inserted.push((at, Cow::Owned(self.chunk(&d, r))));
                self.ch.insert(at, Arc::new(d));
            }
        }
        if (83..88).contains(&what) {
            let n = self.ch.len();
            let mut o: Vec<usize> = (0..n).collect();
            for i in 0..n {
                let j = i + r.b(n - i);
                o.swap(i, j)
            }
            self.ch = o.iter().map(|&i| self.ch[i].clone()).collect();
            e.order = Some(o);
        }
        if what >= 86 {
            if r.p(60) {
                let i = r.b(self.meta.len());
                self.meta[i] = r.n() as u8;
                e.metadata.metalayers = vec![Metalayer {
                    name: "meta".into(),
                    content: self.meta.clone(),
                }];
            }
            if r.p(70) {
                self.vl.clear();
                for i in 0..r.b(3) {
                    let n = r.b(400);
                    self.vl.push(Metalayer {
                        name: format!("v{i}"),
                        content: (0..n).map(|_| r.n() as u8 & 7).collect(),
                    })
                }
                e.metadata.trailer = Some(trailer_with(&self.vl).unwrap());
            }
        }
        e
    }
    pub fn diff<S: Storage>(&self, s: &Snapshot<S>) -> Option<String> {
        if s.nchunks() != self.ch.len() {
            return Some(format!("nchunks {} not {}", s.nchunks(), self.ch.len()));
        }
        if s.nbytes() != self.ch.iter().map(|c| c.len() as i64).sum::<i64>() {
            return Some("nbytes".into());
        }
        match s.metalayers() {
            Ok(m) if m[1].content == self.meta && m[0].content == b"xyz" => {}
            x => return Some(format!("meta {x:?}")),
        }
        match s.vlmetalayers() {
            Ok(m) if m == self.vl => {}
            x => return Some(format!("vlmeta {x:?}")),
        }
        for (i, d) in self.ch.iter().enumerate() {
            let c = match s.read_chunk(i) {
                Ok(c) => c,
                Err(e) => return Some(format!("chunk {i}: {e:?}")),
            };
            match compress::decompress_chunk(&c) {
                Ok(x) if x == **d => {}
                Ok(_) => return Some(format!("chunk {i}: WRONG DATA")),
                Err(e) => return Some(format!("chunk {i}: {e:?}")),
            }
        }
        None
    }
}
fn overlaps(f: &FrameFile<Mem>) -> Option<String> {
    let mut v: Vec<(u64, u64)> = f
        .offsets()
        .iter()
        .enumerate()
        .filter(|(_, o)| *o >> 63 == 0)
        .map(|(i, &o)| (o, o + f.chunk_header(i).unwrap().cbytes as u64))
        .collect();
    v.sort();
    v.dedup();
    if v.windows(2).any(|w| w[0].1 > w[1].0) || v.last().is_some_and(|l| l.1 > f.cbytes()) {
        return Some("overlap".into());
    }
    None
}
pub fn verify(m: &M, content: &[u8], base: usize, suffix: &[u8]) -> Option<String> {
    let f = match FrameFile::with_storage(Mem::new(content.to_vec()), base as u64) {
        Ok(f) => f,
        Err(e) => return Some(format!("open {e:?}")),
    };
    if let Some(e) = m.diff(&f).or_else(|| overlaps(&f)) {
        return Some(e);
    }
    if !content.ends_with(suffix) {
        return Some("suffix gone".into());
    }
    if content.len() - suffix.len() < base + f.frame_len() as usize {
        return Some("frame over suffix".into());
    }
    match Schunk::from_contiguous_frame(&content[base..base + f.frame_len() as usize]) {
        Ok(s) => {
            if s.nchunks() != m.ch.len() as i64 {
                return Some("schunk nchunks".into());
            }
            for (i, d) in m.ch.iter().enumerate() {
                if s.decompress_chunk(i as i64).ok().as_ref() != Some(&**d) {
                    return Some(format!("schunk chunk {i}"));
                }
            }
            None
        }
        Err(e) => Some(format!("schunk: {e:?}")),
    }
}
struct P {
    f: FrameFile<Mem>,
    snaps: Vec<(Snapshot<Mem>, M, bool)>,
}

pub fn run(seed: u64, steps: usize) -> Result<[usize; 6], String> {
    let r = &mut R(seed.wrapping_mul(0x9E3779B97F4A7C15) | 1);
    for _ in 0..5 {
        r.n();
    }
    let kind = [Kind::Reg, Kind::Var, Kind::Vl][r.b(3)];
    let ts = [1, 4, 8][r.b(3)];
    let mut m = M {
        kind,
        cs: [128, 512, 2048, 9000][r.b(4)],
        ts,
        ch: vec![],
        vl: vec![],
        meta: vec![7; 12],
    };
    for _ in 0..r.b(25) {
        let d = m.data(r);
        m.ch.push(Arc::new(d));
    }
    let base = [0, 0, 1000, 4060][r.b(4)];
    let suffix: Vec<u8> = if r.p(40) {
        let n = [1, 30, 50, 700][r.b(4)];
        (0..n).map(|_| r.n() as u8 | 1).collect()
    } else {
        vec![]
    };
    let mut file: Vec<u8> = (0..base).map(|_| r.n() as u8).collect();
    let prefix = file.clone();
    file.extend(m.frame(r));
    file.extend(&suffix);
    let mem = Mem::new(file);
    {
        let mut c = mem.c.lock().unwrap();
        c.nocut = r.p(15);
        c.norepl = r.p(50);
    }
    let sync = r.p(20);
    let nproc = 1 + r.b(3);
    let mk = |mem: &Mem| {
        let mut f = FrameFile::with_storage(mem.fresh(), base as u64).unwrap();
        f.options.sync = sync;
        f
    };
    let mut ps: Vec<P> = (0..nproc)
        .map(|_| P {
            f: mk(&mem),
            snaps: vec![],
        })
        .collect();
    let faulty = r.p(50);
    let mut st = [0; 6];
    for step in 0..steps {
        let who = r.b(nproc);
        if r.p(3) {
            ps[who] = P {
                f: mk(&mem),
                snaps: vec![],
            }
        } // process restarted
        let old = m.clone();
        let before = mem.now();
        // mostly the handle is told by Changed that it has to refresh
        if r.p(20) {
            ps[who]
                .f
                .refresh()
                .map_err(|e| format!("{step}: refresh {e:?}"))?;
        }
        if r.p(15) && old.diff(&ps[who].f).is_none() {
            let s = ps[who].f.snapshot();
            ps[who].snaps.push((s, m.clone(), true));
        }
        if r.p(15) {
            let n = ps[who].snaps.len();
            if n > 0 {
                let i = r.b(n);
                ps[who].snaps.remove(i);
            }
        }
        let compact = r.p(8);
        let mut new = m.clone();
        let e = if compact {
            Edit::default()
        } else {
            new.edit(r)
        };
        let inject = faulty && r.p(25);
        {
            let mut c = mem.c.lock().unwrap();
            c.log.clear();
            c.logging = true;
            c.fail_at = inject.then(|| r.b(8));
            c.fails = if r.p(50) { 1 } else { 99 };
            c.short = r.b(300);
        }
        let lim = r.b(3000) as u64 + 1;
        let res = if compact {
            ps[who].f.compact(lim).map(|_| ())
        } else {
            ps[who].f.commit(&e)
        };
        let log = {
            let mut c = mem.c.lock().unwrap();
            c.fail_at = None;
            c.logging = false;
            std::mem::take(&mut c.log)
        };
        let after = mem.now();
        let ctx = |s: String| {
            format!("seed {seed} step {step} kind {kind:?} base {base} suffix {} sync {sync} nproc {nproc} who {who} compact {compact} inject {inject} res {res:?}: {s}", suffix.len())
        };
        st[0] += 1;
        match &res {
            Ok(()) | Err(FrameError::NotSynced(_)) => m = new,
            Err(FrameError::Changed) => {
                st[1] += 1;
                if nproc == 1 && !faulty {
                    return Err(ctx("changed?".into()));
                }
                if after != before {
                    return Err(ctx("changed file".into()));
                }
                ps[who].f.refresh().map_err(|e| ctx(format!("{e:?}")))?;
            }
            Err(FrameError::Io(_)) if inject => {
                st[2] += 1;
            }
            Err(FrameError::Unfinished { .. }) => return Err(ctx("not done in parts".into())),
            Err(FrameError::Unknown(_)) if inject => {
                st[3] += 1;
                // user calls refresh; torn header is documented
                if verify(&old, &after, base, &suffix).is_some()
                    && verify(&new, &after, base, &suffix).is_some()
                {
                    return Ok(st);
                }
                if verify(&new, &after, base, &suffix).is_none() {
                    m = new
                }
                ps[who].f.refresh().map_err(|e| ctx(format!("{e:?}")))?;
            }
            Err(FrameError::NoRoom | FrameError::NotInPlace(_))
                if after == before || !suffix.is_empty() || mem.c.lock().unwrap().norepl =>
            {
                st[4] += 1;
            }
            Err(e) => return Err(ctx(format!("unexpected {e:?}"))),
        }
        if after[..base] != prefix[..] {
            return Err(ctx("prefix".into()));
        }
        if let Some(e) = verify(&m, &after, base, &suffix) {
            return Err(ctx(e));
        }
        if !matches!(res, Err(FrameError::Changed)) {
            if let Some(e) = m.diff(&ps[who].f) {
                return Err(ctx(format!("own view: {e}")));
            }
        }
        for (i, p) in ps.iter_mut().enumerate() {
            if i != who && after != before {
                p.snaps.iter_mut().for_each(|s| s.2 = false)
            }
            for s in &p.snaps {
                if s.2 {
                    if let Some(e) = s.1.diff(&s.0) {
                        return Err(ctx(format!("snapshot of {i}: {e}")));
                    }
                }
            }
        }
        if sync && inject && res.is_err() {
            // Nothing is believed after a failed sync until the file is opened again.
            ps[who] = P {
                f: mk(&mem),
                snaps: vec![],
            };
        }
        // kills
        if !inject && r.p(20) && res.is_ok() {
            let mut f = before.clone();
            for op in &log {
                let mut states = vec![];
                if let Op::W(p, d) = op {
                    if !(*p as usize >= base
                        && *p as usize + d.len() <= base + ps[who].f.header().len())
                    {
                        let mut c = f.clone();
                        ap(&mut c, op, r.b(d.len()));
                        states.push(c);
                    }
                }
                ap(&mut f, op, usize::MAX);
                states.push(f.clone());
                for s in states {
                    st[5] += 1;
                    let a = verify(&old, &s, base, &suffix);
                    let b = verify(&m, &s, base, &suffix);
                    if a.is_some() && b.is_some() {
                        return Err(ctx(format!("kill: {a:?} {b:?}")));
                    }
                    if r.p(20) {
                        // go on after the kill
                        let mut mm = if b.is_none() { m.clone() } else { old.clone() };
                        let mem2 = Mem::new(s);
                        mem2.c.lock().unwrap().norepl = r.p(50);
                        let mut g = mk(&mem2);
                        for _ in 0..3 {
                            let mut n2 = mm.clone();
                            let e2 = n2.edit(r);
                            let x = g.commit(&e2);
                            if x.is_ok() {
                                mm = n2
                            }
                            if let Some(e) = verify(&mm, &mem2.now(), base, &suffix) {
                                return Err(ctx(format!("after kill ({x:?}): {e}")));
                            }
                        }
                    }
                }
            }
        }
    }
    Ok(st)
}
