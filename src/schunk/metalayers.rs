//! Fixed-size metalayers and VL-metalayers.

use super::*;

/// Named fixed-size metadata stored in a super-chunk frame header.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Metalayer {
    pub name: String,
    pub content: Vec<u8>,
}

/// Compressed content of a VL-metalayer.
#[derive(Clone, Debug)]
pub(super) struct EncodedVlMetalayer {
    pub(super) bytes: Vec<u8>,
    /// Length and hash of the content that was compressed.
    source: (usize, u64),
}

#[cfg(test)]
thread_local! {
    /// Calls of [`EncodedVlMetalayer::fingerprint`] by this thread.
    pub(super) static VLMETA_HASHES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

impl EncodedVlMetalayer {
    pub(super) fn new(content: &[u8], bytes: Vec<u8>) -> Self {
        Self {
            bytes,
            source: Self::fingerprint(content),
        }
    }

    /// What `content` takes at most, compressed as in `encoded` or by default. Data that
    /// does not get smaller is stored behind a header, and too much of it not at all.
    fn size_bound(content: &[u8], encoded: Option<&Self>) -> usize {
        if content.len() > BLOSC2_MAX_BUFFERSIZE as usize {
            return usize::MAX;
        }
        let stored = content.len() + BLOSC2_MAX_OVERHEAD;
        encoded.map_or(stored, |encoded| stored.max(encoded.bytes.len()))
    }

    fn fingerprint(content: &[u8]) -> (usize, u64) {
        use std::hash::Hasher;
        #[cfg(test)]
        VLMETA_HASHES.set(VLMETA_HASHES.get() + 1);
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        hasher.write(content);
        (content.len(), hasher.finish())
    }
}

/// Fixed-size metalayers, variable-length ones and the compressed latter.
pub(super) type FrameMetadata = (
    Vec<Metalayer>,
    Vec<Metalayer>,
    Vec<Option<EncodedVlMetalayer>>,
);

pub(super) fn schunk_b2nd_metalayer(schunk: &Schunk) -> Option<Vec<u8>> {
    schunk
        .metalayer("b2nd")
        .map(<[u8]>::to_vec)
        .or_else(|| schunk.cparams.b2nd_metalayer.clone())
        .or_else(|| schunk.dparams.b2nd_metalayer.clone())
}

pub(super) fn schunk_has_b2nd_slice_dispatch_metalayer(schunk: &Schunk) -> bool {
    schunk.metalayer("b2nd").is_some() || schunk.metalayer("caterva").is_some()
}

/// The entry of `encoded` for a layer, if it still belongs to the content.
pub(super) fn encoded_vlmetalayer<'a>(
    layers: &[Metalayer],
    encoded: &'a [Option<EncodedVlMetalayer>],
    idx: usize,
) -> Option<&'a EncodedVlMetalayer> {
    let content = &layers.get(idx)?.content;
    let encoded = encoded.get(idx)?.as_ref()?;
    (encoded.source.0 == content.len()
        && encoded.source == EncodedVlMetalayer::fingerprint(content))
    .then_some(encoded)
}

impl Schunk {
    /// The fixed metalayers with `content` in the b2nd one.
    pub(super) fn metalayers_with_b2nd(&self, content: &[u8]) -> Result<Vec<Metalayer>, Error> {
        let mut metalayers = self.metalayers.clone();
        match metalayers.iter_mut().find(|layer| layer.name == "b2nd") {
            Some(layer) if content.len() > layer.content.len() => {
                return Err(Error::Invalid("Fixed-size metalayer cannot grow"));
            }
            Some(layer) => layer.content[..content.len()].copy_from_slice(content),
            None if self.attached_frame.is_some() && self.nchunks() > 0 => {
                return Err(Error::NotAllowed(
                    "Cannot add fixed metalayers to attached frame with chunks",
                ));
            }
            None => metalayers.push(Metalayer {
                name: "b2nd".to_string(),
                content: content.to_vec(),
            }),
        }
        validate_metalayers_encoded_size(
            metalayers
                .iter()
                .map(|layer| (layer.name.as_str(), layer.content.as_slice())),
        )?;
        Ok(metalayers)
    }

    /// Add a named fixed-size metalayer.
    pub fn add_metalayer(&mut self, name: &str, content: &[u8]) -> Result<(), Error> {
        self.add_metalayer_index(name, content).map(|_| ())
    }

    /// Add a fixed-size metalayer and return its frame-order index.
    pub fn add_metalayer_index(&mut self, name: &str, content: &[u8]) -> Result<usize, Error> {
        validate_metalayer_name(name)?;
        let _claim = self.begin_metadata_change()?;
        if self.metalayers.iter().any(|layer| layer.name == name) {
            return Err(Error::Invalid("Metalayer already exists"));
        }
        if self.attached_frame.is_some() && self.nchunks() > 0 {
            return Err(Error::NotAllowed(
                "Cannot add fixed metalayers to attached frame with chunks",
            ));
        }
        validate_metalayers_encoded_size(
            self.metalayers
                .iter()
                .map(|layer| (layer.name.as_str(), layer.content.as_slice()))
                .chain(std::iter::once((name, content))),
        )?;

        let mut metalayers = self.metalayers.clone();
        metalayers.push(Metalayer {
            name: name.to_string(),
            content: content.to_vec(),
        });
        let idx = metalayers.len() - 1;
        self.commit_metalayer_state(
            metalayers,
            self.vlmetalayers.clone(),
            self.encoded_vlmetalayers(),
        )?;
        Ok(idx)
    }

    /// Replace an existing fixed-size metalayer payload.
    pub fn update_metalayer(&mut self, name: &str, content: &[u8]) -> Result<(), Error> {
        self.update_metalayer_index(name, content).map(|_| ())
    }

    /// Replace a fixed-size metalayer payload and return its frame-order index.
    pub fn update_metalayer_index(&mut self, name: &str, content: &[u8]) -> Result<usize, Error> {
        validate_metalayer_name(name)?;
        let _claim = self.begin_metadata_change()?;
        let pos = self
            .metalayers
            .iter()
            .position(|layer| layer.name == name)
            .ok_or(Error::NotFound("Metalayer does not exist"))?;
        if content.len() > self.metalayers[pos].content.len() {
            return Err(Error::Invalid("Fixed-size metalayer cannot grow"));
        }
        let mut metalayers = self.metalayers.clone();
        metalayers[pos].content[..content.len()].copy_from_slice(content);
        self.commit_metalayer_state(
            metalayers,
            self.vlmetalayers.clone(),
            self.encoded_vlmetalayers(),
        )?;
        Ok(pos)
    }

    /// Return a metalayer payload by name.
    pub fn metalayer(&self, name: &str) -> Option<&[u8]> {
        self.metalayers
            .iter()
            .find(|layer| layer.name == name)
            .map(|layer| layer.content.as_slice())
    }

    /// Return the frame-order index of a fixed-size metalayer by name.
    pub fn metalayer_index(&self, name: &str) -> Option<usize> {
        self.metalayers.iter().position(|layer| layer.name == name)
    }

    /// Return whether a fixed-size metalayer exists.
    pub fn has_metalayer(&self, name: &str) -> bool {
        self.metalayer_index(name).is_some()
    }

    /// Return fixed-size metalayer names in frame order.
    pub fn metalayer_names(&self) -> Vec<&str> {
        self.metalayers
            .iter()
            .map(|layer| layer.name.as_str())
            .collect()
    }

    /// Remove a metalayer by name and return its payload.
    pub fn remove_metalayer(&mut self, name: &str) -> Option<Vec<u8>> {
        self.try_remove_metalayer(name).ok().flatten()
    }

    /// Remove a metalayer by name and return its payload, preserving in-memory
    /// state if attached-frame persistence fails.
    pub fn try_remove_metalayer(&mut self, name: &str) -> Result<Option<Vec<u8>>, Error> {
        let _claim = self.begin_metadata_change()?;
        let pos = self.metalayers.iter().position(|layer| layer.name == name);
        let Some(pos) = pos else {
            return Ok(None);
        };
        let mut metalayers = self.metalayers.clone();
        let content = metalayers.remove(pos).content;
        self.commit_metalayer_state(
            metalayers,
            self.vlmetalayers.clone(),
            self.encoded_vlmetalayers(),
        )?;
        Ok(Some(content))
    }

    /// C-style fixed-size metalayer existence check: returns the frame-order
    /// index on success, or a negative `BLOSC2_ERROR_*` code.
    pub fn meta_exists_c(&self, name: &str) -> i32 {
        if validate_metalayer_name(name).is_err() {
            return BLOSC2_ERROR_INVALID_PARAM;
        }
        self.metalayer_index(name)
            .map(|idx| idx as i32)
            .unwrap_or(BLOSC2_ERROR_NOT_FOUND)
    }

    /// C-style fixed-size metalayer add: returns the new frame-order index, or
    /// a negative `BLOSC2_ERROR_*` code.
    pub fn meta_add_c(&mut self, name: &str, content: &[u8]) -> i32 {
        match self.add_metalayer_index_c(name, content) {
            Ok(idx) => idx as i32,
            Err(err) => schunk_error_code(err),
        }
    }

    fn add_metalayer_index_c(&mut self, name: &str, content: &[u8]) -> Result<usize, Error> {
        validate_metalayer_name(name)?;
        let _claim = self.begin_metadata_change()?;
        if self.metalayers.iter().any(|layer| layer.name == name) {
            return Err(Error::Invalid("Metalayer already exists"));
        }
        if self.metalayers.len() >= BLOSC2_MAX_METALAYERS {
            return Err(Error::Invalid("Too many metalayers"));
        }
        validate_metalayers_encoded_size(
            self.metalayers
                .iter()
                .map(|layer| (layer.name.as_str(), layer.content.as_slice()))
                .chain(std::iter::once((name, content))),
        )?;

        let mut metalayers = self.metalayers.clone();
        metalayers.push(Metalayer {
            name: name.to_string(),
            content: content.to_vec(),
        });
        let idx = metalayers.len() - 1;
        self.commit_metalayer_state(
            metalayers,
            self.vlmetalayers.clone(),
            self.encoded_vlmetalayers(),
        )?;
        Ok(idx)
    }

    /// C-style fixed-size metalayer update: returns the existing frame-order
    /// index. Matching C-Blosc2, an oversized update returns the index and
    /// leaves the fixed-size payload unchanged.
    pub fn meta_update_c(&mut self, name: &str, content: &[u8]) -> i32 {
        if validate_metalayer_name(name).is_err() {
            return BLOSC2_ERROR_INVALID_PARAM;
        }
        let _claim = match self.begin_metadata_change() {
            Ok(claim) => claim,
            Err(err) => return schunk_error_code(err),
        };
        let Some(pos) = self.metalayer_index(name) else {
            return BLOSC2_ERROR_NOT_FOUND;
        };
        if content.len() > self.metalayers[pos].content.len() {
            return pos as i32;
        }
        let mut metalayers = self.metalayers.clone();
        metalayers[pos].content[..content.len()].copy_from_slice(content);
        if let Err(err) = self.commit_metalayer_state(
            metalayers,
            self.vlmetalayers.clone(),
            self.encoded_vlmetalayers(),
        ) {
            return schunk_error_code(err);
        }
        pos as i32
    }

    /// C-style fixed-size metalayer delete: returns the remaining fixed
    /// metalayer count, or a negative `BLOSC2_ERROR_*` code.
    pub fn meta_delete_c(&mut self, name: &str) -> i32 {
        if validate_metalayer_name(name).is_err() {
            return BLOSC2_ERROR_INVALID_PARAM;
        }
        match self.try_remove_metalayer(name) {
            Ok(Some(_)) => self.metalayers.len() as i32,
            Ok(None) => BLOSC2_ERROR_NOT_FOUND,
            Err(err) => schunk_error_code(err),
        }
    }

    /// C-style fixed-size metalayer names query: returns `(count, names)`.
    pub fn meta_get_names_c(&self) -> (i32, Vec<&str>) {
        (self.metalayers.len() as i32, self.metalayer_names())
    }

    /// Add a named variable-length metalayer.
    pub fn add_vlmetalayer(&mut self, name: &str, content: &[u8]) -> Result<(), Error> {
        self.add_vlmetalayer_inner(name, content, None).map(|_| ())
    }

    /// Add a named variable-length metalayer and return its frame-order index.
    pub fn add_vlmetalayer_index(&mut self, name: &str, content: &[u8]) -> Result<usize, Error> {
        self.add_vlmetalayer_inner(name, content, None)
    }

    /// Add a named variable-length metalayer compressed with explicit
    /// parameters when serialized into a frame.
    pub fn add_vlmetalayer_with_cparams(
        &mut self,
        name: &str,
        content: &[u8],
        cparams: CParams,
    ) -> Result<(), Error> {
        self.add_vlmetalayer_inner(name, content, Some(cparams))
            .map(|_| ())
    }

    fn add_vlmetalayer_inner(
        &mut self,
        name: &str,
        content: &[u8],
        cparams: Option<CParams>,
    ) -> Result<usize, Error> {
        validate_vlmetalayer_name(name)?;
        let _claim = self.begin_metadata_change()?;
        if self.vlmetalayers.iter().any(|layer| layer.name == name) {
            return Err(Error::Invalid("VL-metalayer already exists"));
        }
        let encoded = match cparams {
            Some(params) => Some(EncodedVlMetalayer::new(
                content,
                compress_vlmetalayer_content_with_cparams(content, &params)?,
            )),
            None => None,
        };
        self.validate_vlmetalayer_addition(name, content)?;
        let mut vlmetalayers = self.vlmetalayers.clone();
        let mut vlmetalayer_encoded = self.encoded_vlmetalayers();
        vlmetalayers.push(Metalayer {
            name: name.to_string(),
            content: content.to_vec(),
        });
        vlmetalayer_encoded.push(encoded);
        let idx = vlmetalayers.len() - 1;
        self.commit_metalayer_state(self.metalayers.clone(), vlmetalayers, vlmetalayer_encoded)?;
        Ok(idx)
    }

    /// Check that one more VL-metalayer still fits the frame trailer, whose name
    /// index has a 16-bit size, and that its payload can be compressed.
    fn validate_vlmetalayer_addition(&self, name: &str, content: &[u8]) -> Result<(), Error> {
        if content.len() > BLOSC2_MAX_BUFFERSIZE as usize {
            return Err(Error::Invalid("VL-metalayers too large"));
        }
        validate_vlmetalayers_encoded_size_parts(
            self.vlmetalayers
                .iter()
                .map(|layer| (layer.name.as_str(), 0))
                .chain(std::iter::once((name, 0))),
        )
    }

    /// Check that the frame trailer can hold the VL-metalayers after an update.
    fn validate_vlmetalayer_update(
        &self,
        pos: usize,
        content: &[u8],
        encoded: Option<&EncodedVlMetalayer>,
    ) -> Result<(), Error> {
        let bounds =
            vlmetalayer_size_bounds(&self.vlmetalayers, &self.vlmetalayer_encoded).enumerate();
        let bounds = bounds.map(|(idx, layer)| match idx == pos {
            true => (layer.0, EncodedVlMetalayer::size_bound(content, encoded)),
            false => layer,
        });
        if validate_vlmetalayers_encoded_size_parts(bounds).is_ok() {
            return Ok(());
        }
        let encoded_len = encoded.map_or_else(
            || compress_vlmetalayer_content(content).map(|compressed| compressed.len()),
            |encoded| Ok(encoded.bytes.len()),
        )?;
        let sizes =
            vlmetalayer_encoded_sizes(&self.vlmetalayers, &self.vlmetalayer_encoded).enumerate();
        validate_vlmetalayers_encoded_size_parts(sizes.map(|(idx, layer)| match idx == pos {
            true => (layer.0, encoded_len),
            false => layer,
        }))
    }

    /// Replace an existing variable-length metalayer payload.
    pub fn update_vlmetalayer(&mut self, name: &str, content: &[u8]) -> Result<(), Error> {
        self.update_vlmetalayer_inner(name, content, None)
            .map(|_| ())
    }

    /// Replace an existing variable-length metalayer payload and return its
    /// frame-order index.
    pub fn update_vlmetalayer_index(&mut self, name: &str, content: &[u8]) -> Result<usize, Error> {
        self.update_vlmetalayer_inner(name, content, None)
    }

    /// Replace an existing variable-length metalayer payload and compression
    /// parameters used when serialized into a frame.
    pub fn update_vlmetalayer_with_cparams(
        &mut self,
        name: &str,
        content: &[u8],
        cparams: CParams,
    ) -> Result<(), Error> {
        self.update_vlmetalayer_inner(name, content, Some(cparams))
            .map(|_| ())
    }

    fn update_vlmetalayer_inner(
        &mut self,
        name: &str,
        content: &[u8],
        cparams: Option<CParams>,
    ) -> Result<usize, Error> {
        validate_vlmetalayer_name(name)?;
        let _claim = self.begin_metadata_change()?;
        let pos = self
            .vlmetalayers
            .iter()
            .position(|layer| layer.name == name)
            .ok_or(Error::NotFound("VL-metalayer does not exist"))?;
        let encoded = match cparams {
            Some(params) => Some(EncodedVlMetalayer::new(
                content,
                compress_vlmetalayer_content_with_cparams(content, &params)?,
            )),
            None => None,
        };
        self.validate_vlmetalayer_update(pos, content, encoded.as_ref())?;
        let mut vlmetalayers = self.vlmetalayers.clone();
        let mut vlmetalayer_encoded = self.encoded_vlmetalayers();
        vlmetalayers[pos].content.clear();
        vlmetalayers[pos].content.extend_from_slice(content);
        vlmetalayer_encoded[pos] = encoded;
        self.commit_metalayer_state(self.metalayers.clone(), vlmetalayers, vlmetalayer_encoded)?;
        Ok(pos)
    }

    /// Return a variable-length metalayer payload by name.
    pub fn vlmetalayer(&self, name: &str) -> Option<&[u8]> {
        self.vlmetalayers
            .iter()
            .find(|layer| layer.name == name)
            .map(|layer| layer.content.as_slice())
    }

    /// Return the frame-order index of a variable-length metalayer by name.
    pub fn vlmetalayer_index(&self, name: &str) -> Option<usize> {
        self.vlmetalayers
            .iter()
            .position(|layer| layer.name == name)
    }

    /// Return whether a variable-length metalayer exists.
    pub fn has_vlmetalayer(&self, name: &str) -> bool {
        self.vlmetalayer_index(name).is_some()
    }

    /// Remove a variable-length metalayer by name and return its payload.
    pub fn remove_vlmetalayer(&mut self, name: &str) -> Option<Vec<u8>> {
        self.try_remove_vlmetalayer(name).ok().flatten()
    }

    /// Remove a variable-length metalayer by name and return its payload,
    /// preserving in-memory state if attached-frame persistence fails.
    pub fn try_remove_vlmetalayer(&mut self, name: &str) -> Result<Option<Vec<u8>>, Error> {
        let _claim = self.begin_metadata_change()?;
        let pos = self
            .vlmetalayers
            .iter()
            .position(|layer| layer.name == name);
        let Some(pos) = pos else {
            return Ok(None);
        };
        let mut vlmetalayers = self.vlmetalayers.clone();
        let mut vlmetalayer_encoded = self.encoded_vlmetalayers();
        vlmetalayer_encoded.remove(pos);
        let content = vlmetalayers.remove(pos).content;
        self.commit_metalayer_state(self.metalayers.clone(), vlmetalayers, vlmetalayer_encoded)?;
        Ok(Some(content))
    }

    /// Return VL-metalayer names in frame order.
    pub fn vlmetalayer_names(&self) -> Vec<&str> {
        self.vlmetalayers
            .iter()
            .map(|layer| layer.name.as_str())
            .collect()
    }

    /// C-style variable-length metalayer existence check: returns the
    /// frame-order index on success, or a negative `BLOSC2_ERROR_*` code.
    pub fn vlmeta_exists_c(&self, name: &str) -> i32 {
        if validate_vlmetalayer_name(name).is_err() {
            return BLOSC2_ERROR_INVALID_PARAM;
        }
        self.vlmetalayer_index(name)
            .map(|idx| idx as i32)
            .unwrap_or(BLOSC2_ERROR_NOT_FOUND)
    }

    /// C-style variable-length metalayer add: returns the new frame-order
    /// index, or a negative `BLOSC2_ERROR_*` code.
    pub fn vlmeta_add_c(&mut self, name: &str, content: &[u8]) -> i32 {
        match self.add_vlmetalayer_index_c(name, content, None) {
            Ok(idx) => idx as i32,
            Err(err) => schunk_error_code(err),
        }
    }

    pub(super) fn add_vlmetalayer_index_c(
        &mut self,
        name: &str,
        content: &[u8],
        cparams: Option<CParams>,
    ) -> Result<usize, Error> {
        validate_vlmetalayer_name(name)?;
        let _claim = self.begin_metadata_change()?;
        if content.len() > BLOSC2_MAX_BUFFERSIZE as usize {
            return Err(Error::Invalid("VL-metalayer content too large"));
        }
        if self.vlmetalayers.iter().any(|layer| layer.name == name) {
            return Err(Error::Invalid("VL-metalayer already exists"));
        }
        if self.vlmetalayers.len() >= BLOSC2_MAX_VLMETALAYERS {
            return Err(Error::Invalid("Too many VL-metalayers"));
        }
        let encoded = match cparams {
            Some(params) => Some(EncodedVlMetalayer::new(
                content,
                compress_vlmetalayer_content_with_cparams(content, &params)?,
            )),
            None => None,
        };
        self.validate_vlmetalayer_addition(name, content)?;
        let mut vlmetalayers = self.vlmetalayers.clone();
        let mut vlmetalayer_encoded = self.encoded_vlmetalayers();
        vlmetalayers.push(Metalayer {
            name: name.to_string(),
            content: content.to_vec(),
        });
        vlmetalayer_encoded.push(encoded);
        let idx = vlmetalayers.len() - 1;
        self.commit_metalayer_state(self.metalayers.clone(), vlmetalayers, vlmetalayer_encoded)?;
        Ok(idx)
    }

    /// C-style variable-length metalayer update: returns the existing
    /// frame-order index, or a negative `BLOSC2_ERROR_*` code.
    pub fn vlmeta_update_c(&mut self, name: &str, content: &[u8]) -> i32 {
        match self.update_vlmetalayer_index_c(name, content, None) {
            Ok(idx) => idx as i32,
            Err(err) => schunk_error_code(err),
        }
    }

    pub(super) fn update_vlmetalayer_index_c(
        &mut self,
        name: &str,
        content: &[u8],
        cparams: Option<CParams>,
    ) -> Result<usize, Error> {
        validate_vlmetalayer_name(name)?;
        let _claim = self.begin_metadata_change()?;
        if content.len() > BLOSC2_MAX_BUFFERSIZE as usize {
            return Err(Error::Invalid("VL-metalayer content too large"));
        }
        let pos = self
            .vlmetalayers
            .iter()
            .position(|layer| layer.name == name)
            .ok_or(Error::NotFound("VL-metalayer does not exist"))?;
        let encoded = match cparams {
            Some(params) => Some(EncodedVlMetalayer::new(
                content,
                compress_vlmetalayer_content_with_cparams(content, &params)?,
            )),
            None => None,
        };
        self.validate_vlmetalayer_update(pos, content, encoded.as_ref())?;
        let mut vlmetalayers = self.vlmetalayers.clone();
        let mut vlmetalayer_encoded = self.encoded_vlmetalayers();
        vlmetalayers[pos].content.clear();
        vlmetalayers[pos].content.extend_from_slice(content);
        vlmetalayer_encoded[pos] = encoded;
        self.commit_metalayer_state(self.metalayers.clone(), vlmetalayers, vlmetalayer_encoded)?;
        Ok(pos)
    }

    /// C-style variable-length metalayer delete: returns the remaining
    /// VL-metalayer count, or a negative `BLOSC2_ERROR_*` code.
    pub fn vlmeta_delete_c(&mut self, name: &str) -> i32 {
        if validate_vlmetalayer_name(name).is_err() {
            return BLOSC2_ERROR_INVALID_PARAM;
        }
        match self.try_remove_vlmetalayer(name) {
            Ok(Some(_)) => self.vlmetalayers.len() as i32,
            Ok(None) => BLOSC2_ERROR_NOT_FOUND,
            Err(err) => schunk_error_code(err),
        }
    }

    /// C-style variable-length metalayer names query: returns `(count, names)`.
    pub fn vlmeta_get_names_c(&self) -> (i32, Vec<&str>) {
        (self.vlmetalayers.len() as i32, self.vlmetalayer_names())
    }

    /// Copy the VL-metalayers to a new schunk in memory, which is useless after an error.
    pub(crate) fn copy_vlmetalayers_to(&self, dst: &mut Schunk) -> Result<(), Error> {
        for (idx, layer) in self.vlmetalayers.iter().enumerate() {
            let encoded = match self.encoded_vlmetalayer(idx) {
                Some(encoded) => encoded.clone(),
                None => {
                    if dst
                        .vlmetalayers
                        .iter()
                        .any(|other| other.name == layer.name)
                    {
                        return Err(Error::Invalid("VL-metalayer already exists"));
                    }
                    let bytes = compress_vlmetalayer_content(&layer.content)?;
                    EncodedVlMetalayer::new(&layer.content, bytes)
                }
            };
            dst.vlmetalayers.push(layer.clone());
            dst.vlmetalayer_encoded.push(Some(encoded));
        }
        if dst.vlmetalayers.len() > BLOSC2_MAX_VLMETALAYERS {
            return Err(Error::Invalid("Too many VL-metalayers"));
        }
        // This looks at the content of all layers, so only do it once.
        validate_vlmetalayers_encoded_size_parts(vlmetalayer_encoded_sizes(
            &dst.vlmetalayers,
            &dst.vlmetalayer_encoded,
        ))
    }

    /// Compressed content of VL-metalayer `idx` if it is known. The layers are
    /// public, so they may have been edited, added or removed since.
    pub(super) fn encoded_vlmetalayer(&self, idx: usize) -> Option<&EncodedVlMetalayer> {
        encoded_vlmetalayer(&self.vlmetalayers, &self.vlmetalayer_encoded, idx)
    }

    /// [`Self::encoded_vlmetalayer`] of all layers.
    pub(super) fn encoded_vlmetalayers(&self) -> Vec<Option<EncodedVlMetalayer>> {
        (0..self.vlmetalayers.len())
            .map(|idx| self.encoded_vlmetalayer(idx).cloned())
            .collect()
    }
}

/// Names and compressed sizes of VL-metalayers.
fn vlmetalayer_encoded_sizes<'a>(
    layers: &'a [Metalayer],
    encoded: &'a [Option<EncodedVlMetalayer>],
) -> impl Iterator<Item = (&'a str, usize)> {
    layers.iter().enumerate().map(|(idx, layer)| {
        let len = encoded_vlmetalayer(layers, encoded, idx).map_or_else(
            || {
                compress_vlmetalayer_content(&layer.content)
                    .map(|compressed| compressed.len())
                    .unwrap_or(usize::MAX)
            },
            |encoded| encoded.bytes.len(),
        );
        (layer.name.as_str(), len)
    })
}

/// Upper bounds of [`vlmetalayer_encoded_sizes`] that take no compression.
fn vlmetalayer_size_bounds<'a>(
    layers: &'a [Metalayer],
    encoded: &'a [Option<EncodedVlMetalayer>],
) -> impl Iterator<Item = (&'a str, usize)> {
    layers.iter().enumerate().map(|(idx, layer)| {
        let encoded = encoded.get(idx).and_then(Option::as_ref);
        let bound = EncodedVlMetalayer::size_bound(&layer.content, encoded);
        (layer.name.as_str(), bound)
    })
}

/// Check that the metalayers, which are public, can be written to a frame.
pub(super) fn validate_info(info: &FrameInfo<'_>) -> std::io::Result<()> {
    let (layers, encoded) = (info.vlmetalayers, info.vlmetalayer_encoded);
    let fixed = info.metalayers.iter();
    let result = match layers.len() > BLOSC2_MAX_VLMETALAYERS {
        true => Err(Error::Invalid("Too many VL-metalayers")),
        false => validate_metalayers_encoded_size(
            fixed.map(|layer| (layer.name.as_str(), layer.content.as_slice())),
        )
        .and_then(|_| {
            validate_vlmetalayers_encoded_size_parts(vlmetalayer_size_bounds(layers, encoded))
                .or_else(|_| {
                    let sizes = vlmetalayer_encoded_sizes(layers, encoded);
                    validate_vlmetalayers_encoded_size_parts(sizes)
                })
        }),
    };
    result
        .map(|_| ())
        .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))
}

/// Check that a metalayer name fits in the on-disk format.
pub(super) fn validate_metalayer_name(name: &str) -> Result<(), Error> {
    if name.len() > 31 {
        return Err(Error::Invalid("Metalayer name too large"));
    }
    if name.as_bytes().contains(&0) {
        return Err(Error::Invalid("Metalayer name contains embedded NUL"));
    }
    Ok(())
}

/// Check that a VL-metalayer name fits in the on-disk format.
pub(super) fn validate_vlmetalayer_name(name: &str) -> Result<(), Error> {
    if name.len() > 31 {
        return Err(Error::Invalid("VL-metalayer name too large"));
    }
    if name.as_bytes().contains(&0) {
        return Err(Error::Invalid("VL-metalayer name contains embedded NUL"));
    }
    Ok(())
}

pub(super) fn compress_vlmetalayer_content(content: &[u8]) -> Result<Vec<u8>, Error> {
    compress_vlmetalayer_content_with_cparams(content, &CParams::default())
}

fn compress_vlmetalayer_content_with_cparams(
    content: &[u8],
    cparams: &CParams,
) -> Result<Vec<u8>, Error> {
    let mut cparams = cparams.clone();
    // That is for the data of chunks. Callers often pass the parameters of the schunk.
    cparams.prefilter = None;
    cparams.prefilter_full_write = false;
    // C cannot read zeros that are not a multiple of the typesize.
    if cparams.typesize > 0
        && !content.len().is_multiple_of(cparams.typesize as usize)
        && content.iter().all(|&byte| byte == 0)
    {
        cparams.typesize = 1;
    }
    // Opening a frame decodes them with the default `DParams`.
    Ok(compress::compress_schunk_chunk(content, &cparams, 0)?)
}

/// Reject VL-metalayer sets whose msgpack-encoded trailer would overflow the
/// signed 32-bit size fields used by the frame format.
pub(super) fn validate_vlmetalayers_encoded_size_parts<'a>(
    layers: impl Iterator<Item = (&'a str, usize)>,
) -> Result<(), Error> {
    let mut index_len = 3usize + 3; // uint16 size + map16 count
    let mut values_len = 3usize; // array16 count
    for (name, compressed_len) in layers {
        validate_vlmetalayer_name(name)?;
        index_len = index_len
            .checked_add(encoded_str_len(name))
            .and_then(|len| len.checked_add(5))
            .ok_or(Error::Invalid("VL-metalayers too large"))?;
        values_len = values_len
            .checked_add(5)
            .and_then(|len| len.checked_add(compressed_len))
            .ok_or(Error::Invalid("VL-metalayers too large"))?;
    }
    if index_len > u16::MAX as usize {
        return Err(Error::Frame("VL-metalayer index too large"));
    }
    if index_len
        .checked_add(values_len)
        .and_then(|len| len.checked_add(23))
        .is_none_or(|len| len > i32::MAX as usize)
    {
        return Err(Error::Invalid("VL-metalayers too large"));
    }
    Ok(())
}

/// Encoded length in bytes of a msgpack string carrying the given name.
fn encoded_str_len(name: &str) -> usize {
    if name.len() <= 31 {
        1 + name.len()
    } else if name.len() <= u8::MAX as usize {
        2 + name.len()
    } else {
        3 + name.len()
    }
}

/// Reject metalayer sets whose msgpack-encoded header would overflow the
/// signed 32-bit size fields used by the frame format.
pub(super) fn validate_metalayers_encoded_size<'a>(
    layers: impl Iterator<Item = (&'a str, &'a [u8])>,
) -> Result<(), Error> {
    let mut index_len = 1usize + 1 + 2 + 3; // array3 + uint16 size + map16 count
    let mut values_len = 3usize; // array16 count
    let mut count = 0usize;
    for (name, content) in layers {
        validate_metalayer_name(name)?;
        count += 1;
        if count > BLOSC2_MAX_METALAYERS {
            return Err(Error::Invalid("Too many metalayers"));
        }
        index_len = index_len
            .checked_add(encoded_str_len(name))
            .and_then(|len| len.checked_add(5))
            .ok_or(Error::Invalid("Metalayers too large"))?;
        values_len = values_len
            .checked_add(5)
            .and_then(|len| len.checked_add(content.len()))
            .ok_or(Error::Invalid("Metalayers too large"))?;
    }
    if index_len > u16::MAX as usize {
        return Err(Error::Invalid("Metalayers too large"));
    }
    if index_len
        .checked_add(values_len)
        .and_then(|len| len.checked_add(frame::FRAME_HEADER_MIN_LEN))
        .is_none_or(|len| len > i32::MAX as usize)
    {
        return Err(Error::Invalid("Metalayers too large"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schunk::test_util::*;

    fn first_vlmetalayer_cbuffer(frame: &[u8], data_cbytes: usize) -> Vec<u8> {
        let header_size = i32::from_be_bytes(frame[11..15].try_into().unwrap()) as usize;
        let data_end = header_size + data_cbytes;
        let offsets_header = ChunkHeader::read(&frame[data_end..]).unwrap();
        let trailer_start = data_end + offsets_header.cbytes as usize;
        let index_size = u16::from_be_bytes(
            frame[trailer_start + 4..trailer_start + 6]
                .try_into()
                .unwrap(),
        ) as usize;
        let content_marker_pos = trailer_start + 3 + index_size + 3;
        assert_eq!(frame[content_marker_pos], 0xC6);
        let content_len = u32::from_be_bytes(
            frame[content_marker_pos + 1..content_marker_pos + 5]
                .try_into()
                .unwrap(),
        ) as usize;
        frame[content_marker_pos + 5..content_marker_pos + 5 + content_len].to_vec()
    }

    #[test]
    fn test_schunk_metalayers_roundtrip_in_frame() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        schunk.append_buffer(b"payload").unwrap();
        assert_eq!(
            schunk.add_metalayer_index("author", b"pure-rust").unwrap(),
            0
        );
        assert_eq!(
            schunk
                .add_metalayer_index("revision", &[1, 2, 3, 4])
                .unwrap(),
            1
        );
        schunk.add_metalayer("", b"empty-name").unwrap();
        assert_eq!(blosc2_meta_add_c(&mut schunk, "short", b"short-tail", 5), 3);
        assert_eq!(schunk.metalayer("short"), Some(&b"short"[..]));
        assert_eq!(
            blosc2_meta_add_c(&mut schunk, "badlen", b"bad", 4),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert!(schunk.add_metalayer("author", b"duplicate").is_err());
        assert_eq!(
            schunk.update_metalayer_index("author", b"updated").unwrap(),
            0
        );
        assert_eq!(
            blosc2_meta_update_c(&mut schunk, "short", b"tiny-tail", 4),
            3
        );
        assert_eq!(schunk.metalayer("short"), Some(&b"tinyt"[..]));

        assert_eq!(schunk.metalayers.len(), 4);
        assert_eq!(schunk.metalayer("author"), Some(&b"updatedst"[..]));
        assert_eq!(schunk.metalayer_index("author"), Some(0));
        assert!(schunk.has_metalayer("revision"));
        assert_eq!(
            schunk.metalayer_names(),
            vec!["author", "revision", "", "short"]
        );
        assert_eq!(schunk.remove_metalayer("revision"), Some(vec![1, 2, 3, 4]));
        schunk.add_metalayer("revision", &[5, 6]).unwrap();
        assert_eq!(schunk.metalayer_index("revision"), Some(3));
        assert!(!schunk.has_metalayer("missing"));
        assert_eq!(
            schunk.metalayer_names(),
            vec!["author", "", "short", "revision"]
        );

        let frame = schunk.to_contiguous_frame().unwrap();
        let header_size = i32::from_be_bytes(frame[11..15].try_into().unwrap()) as usize;
        assert!(header_size > frame::FRAME_HEADER_MIN_LEN);

        let restored = Schunk::from_contiguous_frame(&frame).unwrap();
        assert_eq!(restored.decompress_all().unwrap(), b"payload");
        assert_eq!(restored.metalayer("author"), Some(&b"updatedst"[..]));
        assert_eq!(restored.metalayer(""), Some(&b"empty-name"[..]));
        assert_eq!(restored.metalayer("short"), Some(&b"tinyt"[..]));
        assert_eq!(restored.metalayer("revision"), Some(&[5, 6][..]));
        assert_eq!(restored.metalayer_index(""), Some(1));
        assert_eq!(
            restored.metalayer_names(),
            vec!["author", "", "short", "revision"]
        );
    }

    #[test]
    fn test_c_style_metalayer_add_rejects_overlong_name_before_mutation() {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(b"payload").unwrap();
        let long_name = "x".repeat(32);

        assert_eq!(
            blosc2_meta_add(&mut schunk, &long_name, b"x"),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            schunk.add_metalayer_index_c(&long_name, b"x"),
            Err(Error::Invalid("Metalayer name too large"))
        );
        assert_eq!(
            blosc2_meta_exists(&schunk, &long_name),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(schunk.metalayer(&long_name), None);
        assert!(blosc2_schunk_to_buffer(&schunk).0 > 0);

        let mut vl_schunk = Schunk::new(CParams::default(), DParams::default());
        vl_schunk.append_buffer(b"payload").unwrap();
        assert_eq!(
            blosc2_vlmeta_add(&mut vl_schunk, &long_name, b"vl", None),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            vl_schunk.add_vlmetalayer_index_c(&long_name, b"vl", None),
            Err(Error::Invalid("VL-metalayer name too large"))
        );
        assert_eq!(
            blosc2_vlmeta_exists(&vl_schunk, &long_name),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(vl_schunk.vlmetalayer(&long_name), None);
        assert!(blosc2_schunk_to_buffer(&vl_schunk).0 > 0);

        let mut full_fixed = Schunk::new(CParams::default(), DParams::default());
        for idx in 0..BLOSC2_MAX_METALAYERS {
            full_fixed.add_metalayer(&format!("m{idx}"), b"x").unwrap();
        }
        assert_eq!(
            full_fixed.add_metalayer_index_c(&long_name, b"x"),
            Err(Error::Invalid("Metalayer name too large"))
        );

        let mut full_vl = Schunk::new(CParams::default(), DParams::default());
        full_vl.vlmetalayers = (0..BLOSC2_MAX_VLMETALAYERS)
            .map(|idx| Metalayer {
                name: format!("vl{idx}"),
                content: Vec::new(),
            })
            .collect();
        full_vl.vlmetalayer_encoded = vec![None; BLOSC2_MAX_VLMETALAYERS];
        assert_eq!(
            full_vl.add_vlmetalayer_index_c(&long_name, b"vl", None),
            Err(Error::Invalid("VL-metalayer name too large"))
        );
    }

    #[test]
    fn test_schunk_metalayers_reject_invalid_inputs() {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());

        schunk.add_metalayer("", b"data").unwrap();
        assert_eq!(schunk.metalayer(""), Some(&b"data"[..]));

        let large_name = "x".repeat(32);
        assert!(schunk.add_metalayer(&large_name, b"data").is_err());
        assert_eq!(
            schunk.add_metalayer("nul\0name", b"data"),
            Err(Error::Invalid("Metalayer name contains embedded NUL"))
        );
        assert_eq!(
            blosc2_meta_add(&mut schunk, "nul\0name", b"data"),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            blosc2_meta_exists(&schunk, "nul\0name"),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert!(schunk.update_metalayer("missing", b"data").is_err());
        schunk.add_metalayer("fixed", b"abc").unwrap();
        schunk.update_metalayer("fixed", b"x").unwrap();
        assert_eq!(schunk.metalayer("fixed"), Some(&b"xbc"[..]));
        assert_eq!(schunk.meta_exists_c("fixed"), 1);
        assert_eq!(blosc2_meta_exists(&schunk, "fixed"), 1);
        assert_eq!(schunk.meta_update_c("fixed", b"yz"), 1);
        assert_eq!(schunk.metalayer("fixed"), Some(&b"yzc"[..]));
        assert_eq!(blosc2_meta_update(&mut schunk, "fixed", b"qw"), 1);
        assert_eq!(
            blosc2_meta_get(&schunk, "fixed"),
            (1, Some(b"qwc".to_vec()))
        );
        assert_eq!(schunk.meta_update_c("fixed", b"abcd"), 1);
        assert_eq!(schunk.metalayer("fixed"), Some(&b"qwc"[..]));
        assert_eq!(
            blosc2_meta_exists(&schunk, "missing"),
            BLOSC2_ERROR_NOT_FOUND
        );
        assert_eq!(
            blosc2_meta_get(&schunk, "missing"),
            (BLOSC2_ERROR_NOT_FOUND, None)
        );
        assert_eq!(
            schunk.meta_update_c(&large_name, b"data"),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(blosc2_meta_add(&mut schunk, "second", b"data"), 2);
        let (count, names) = blosc2_meta_get_names(&schunk);
        assert_eq!(count, names.len() as i32);
        assert_eq!(blosc2_meta_delete(&mut schunk, "fixed"), count - 1);
        assert_eq!(
            blosc2_meta_delete(&mut schunk, "fixed"),
            BLOSC2_ERROR_NOT_FOUND
        );
        assert_eq!(
            schunk.update_metalayer("fixed", b"abcd"),
            Err(Error::NotFound("Metalayer does not exist"))
        );
        assert_eq!(
            schunk.add_vlmetalayer("nul\0vl", b"data"),
            Err(Error::Invalid("VL-metalayer name contains embedded NUL"))
        );
        assert_eq!(
            blosc2_vlmeta_add(&mut schunk, "nul\0vl", b"data", None),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            blosc2_vlmeta_exists(&schunk, "nul\0vl"),
            BLOSC2_ERROR_INVALID_PARAM
        );
    }

    #[test]
    fn test_attached_metalayer_mutations_commit_after_persistence() {
        let dir = tempfile::tempdir().unwrap();
        let missing_frame = dir.path().join("missing").join("attached.b2frame");
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(b"payload").unwrap();
        schunk.add_metalayer("fixed", b"old").unwrap();
        schunk.add_vlmetalayer("vl", b"old-vl").unwrap();
        schunk.attach(missing_frame, FrameStorage::Contiguous);

        assert!(schunk.add_metalayer("new", b"meta").is_err());
        assert_eq!(schunk.metalayer("new"), None);

        assert!(schunk.update_metalayer("fixed", b"new").is_err());
        assert_eq!(schunk.metalayer("fixed"), Some(&b"old"[..]));

        assert!(schunk.add_vlmetalayer("new-vl", b"meta").is_err());
        assert_eq!(schunk.vlmetalayer("new-vl"), None);

        assert!(schunk.update_vlmetalayer("vl", b"new-vl").is_err());
        assert_eq!(schunk.vlmetalayer("vl"), Some(&b"old-vl"[..]));
    }

    #[test]
    fn test_attached_metalayer_delete_side_effects() {
        let dir = tempfile::tempdir().unwrap();
        let missing_frame = dir.path().join("missing").join("attached.b2frame");
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(b"payload").unwrap();
        schunk.add_metalayer("fixed", b"old").unwrap();
        schunk.add_vlmetalayer("vl", b"old-vl").unwrap();
        schunk.attach(missing_frame, FrameStorage::Contiguous);

        assert!(schunk.try_remove_metalayer("fixed").is_err());
        assert_eq!(schunk.metalayer("fixed"), Some(&b"old"[..]));
        assert_eq!(schunk.meta_delete_c("fixed"), BLOSC2_ERROR_FILE_OPEN);
        assert_eq!(schunk.metalayer("fixed"), Some(&b"old"[..]));

        assert!(schunk.try_remove_vlmetalayer("vl").is_err());
        assert_eq!(schunk.vlmetalayer("vl"), Some(&b"old-vl"[..]));
        assert_eq!(schunk.vlmeta_delete_c("vl"), BLOSC2_ERROR_FILE_OPEN);
        assert_eq!(schunk.vlmetalayer("vl"), Some(&b"old-vl"[..]));
    }

    #[test]
    fn test_schunk_vlmetalayers_roundtrip_in_frame() {
        let cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_FORWARD_COMPAT_SPLIT,
            filters: [0, 0, 0, 0, 0, BLOSC_SHUFFLE],
            ..Default::default()
        };
        let mut schunk = Schunk::new(cparams, DParams::default());
        schunk.append_buffer(b"payload").unwrap();

        let long_content = b"variable metalayer payload ".repeat(32);
        assert_eq!(
            schunk
                .add_vlmetalayer_index("vlmeta1", &long_content)
                .unwrap(),
            0
        );
        assert_eq!(blosc2_vlmeta_add(&mut schunk, "vlmeta2", b"small", None), 1);
        schunk.add_vlmetalayer("", b"empty-vl-name").unwrap();
        assert_eq!(schunk.vlmetalayer_index("vlmeta1"), Some(0));
        assert_eq!(schunk.vlmetalayer_index(""), Some(2));
        assert_eq!(blosc2_vlmeta_exists(&schunk, "vlmeta2"), 1);
        assert!(schunk.has_vlmetalayer("vlmeta2"));
        assert!(!schunk.has_vlmetalayer("missing"));
        assert_eq!(schunk.vlmetalayer_names(), vec!["vlmeta1", "vlmeta2", ""]);
        assert!(schunk.add_vlmetalayer("vlmeta2", b"duplicate").is_err());
        assert_eq!(
            schunk
                .update_vlmetalayer_index("vlmeta2", b"updated")
                .unwrap(),
            1
        );

        assert_eq!(schunk.vlmetalayer("vlmeta1"), Some(long_content.as_slice()));
        assert_eq!(
            blosc2_vlmeta_get(&schunk, "vlmeta2"),
            (1, Some(b"updated".to_vec()))
        );
        let (count, names) = blosc2_vlmeta_get_names(&schunk);
        assert_eq!(count, 3);
        assert_eq!(names, vec!["vlmeta1", "vlmeta2", ""]);
        assert_eq!(
            schunk.remove_vlmetalayer("vlmeta2"),
            Some(b"updated".to_vec())
        );
        assert_eq!(
            blosc2_vlmeta_exists(&schunk, "vlmeta2"),
            BLOSC2_ERROR_NOT_FOUND
        );
        assert_eq!(
            blosc2_vlmeta_get(&schunk, "vlmeta2"),
            (BLOSC2_ERROR_NOT_FOUND, None)
        );
        assert_eq!(
            blosc2_vlmeta_add(&mut schunk, "vlmeta2", b"restored", None),
            2
        );
        assert_eq!(
            blosc2_vlmeta_add_c(&mut schunk, "vlmeta3", b"short-tail", 5, None),
            3
        );
        assert_eq!(schunk.vlmetalayer("vlmeta3"), Some(&b"short"[..]));
        assert_eq!(
            blosc2_vlmeta_add_c(&mut schunk, "badlen", b"bad", 4, None),
            BLOSC2_ERROR_INVALID_PARAM
        );
        assert_eq!(
            blosc2_vlmeta_update(&mut schunk, "vlmeta2", b"restored2", None),
            2
        );
        assert_eq!(
            blosc2_vlmeta_update_c(&mut schunk, "vlmeta3", b"tiny-tail", 4, None),
            3
        );
        assert_eq!(schunk.vlmetalayer("vlmeta3"), Some(&b"tiny"[..]));
        assert_eq!(
            blosc2_vlmeta_update(
                &mut schunk,
                "vlmeta2",
                b"restored3",
                Some(CParams::default()),
            ),
            2
        );
        assert_eq!(
            blosc2_vlmeta_get(&schunk, "vlmeta2"),
            (2, Some(b"restored3".to_vec()))
        );
        assert_eq!(
            blosc2_vlmeta_get(&schunk, "vlmeta3"),
            (3, Some(b"tiny".to_vec()))
        );
        assert_eq!(blosc2_vlmeta_delete(&mut schunk, "vlmeta2"), 3);
        assert_eq!(
            blosc2_vlmeta_delete(&mut schunk, "vlmeta2"),
            BLOSC2_ERROR_NOT_FOUND
        );
        assert_eq!(
            blosc2_vlmeta_add(&mut schunk, "vlmeta2", b"restored", None),
            3
        );

        let frame = schunk.to_contiguous_frame().unwrap();
        assert_eq!(frame[68], 0xC3);
        let stored = first_vlmetalayer_cbuffer(&frame, schunk.cbytes as usize);
        let header = ChunkHeader::read(&stored).unwrap();
        assert_eq!(header.typesize, 8);
        assert_eq!(header.filters[BLOSC2_MAX_FILTERS - 1], BLOSC_SHUFFLE);
        assert_eq!(header.flags & BLOSC_DONT_SPLIT, 0);

        let restored = Schunk::from_contiguous_frame(&frame).unwrap();
        assert_eq!(restored.decompress_all().unwrap(), b"payload");
        assert_eq!(
            restored.vlmetalayer("vlmeta1"),
            Some(long_content.as_slice())
        );
        assert_eq!(restored.vlmetalayer_index(""), Some(1));
        assert!(restored.has_vlmetalayer("vlmeta2"));
        assert_eq!(
            restored.vlmetalayer_names(),
            vec!["vlmeta1", "", "vlmeta3", "vlmeta2"]
        );
        assert_eq!(restored.vlmetalayer("vlmeta3"), Some(&b"tiny"[..]));
        assert_eq!(restored.vlmetalayer("vlmeta2"), Some(&b"restored"[..]));
        assert_eq!(restored.vlmetalayer(""), Some(&b"empty-vl-name"[..]));
    }

    #[test]
    fn test_schunk_vlmetalayer_writer_uses_vl_frame_limit() {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(b"payload").unwrap();
        for idx in 0..BLOSC2_MAX_METALAYERS {
            let name = format!("vl{idx}");
            let content = format!("content-{idx}");
            schunk.add_vlmetalayer(&name, content.as_bytes()).unwrap();
        }

        let restored =
            Schunk::from_contiguous_frame(&schunk.to_contiguous_frame().unwrap()).unwrap();
        for idx in 0..BLOSC2_MAX_METALAYERS {
            let name = format!("vl{idx}");
            let content = format!("content-{idx}");
            assert_eq!(
                restored.vlmetalayer(&name),
                Some(content.as_bytes()),
                "{name}"
            );
        }

        assert_eq!(
            schunk
                .add_vlmetalayer_index("overflow", b"in-memory-overflow")
                .unwrap(),
            BLOSC2_MAX_METALAYERS
        );
        assert_eq!(
            schunk.vlmetalayer("overflow"),
            Some(&b"in-memory-overflow"[..])
        );
        assert_eq!(
            blosc2_vlmeta_add(&mut schunk, "overflow-c", b"in-memory-overflow-c", None),
            (BLOSC2_MAX_METALAYERS + 1) as i32
        );
        assert_eq!(
            schunk.vlmetalayer("overflow-c"),
            Some(&b"in-memory-overflow-c"[..])
        );
        let restored =
            Schunk::from_contiguous_frame(&schunk.to_contiguous_frame().unwrap()).unwrap();
        assert_eq!(
            restored.vlmetalayer("overflow-c"),
            Some(&b"in-memory-overflow-c"[..])
        );
        assert!(blosc2_schunk_to_buffer(&schunk).0 > 0);
    }

    #[test]
    fn test_schunk_vlmetalayers_preserve_custom_cparams() {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());
        schunk.append_buffer(b"payload").unwrap();
        let vl_cparams = CParams {
            compcode: BLOSC_LZ4,
            clevel: 5,
            typesize: 1,
            splitmode: BLOSC_NEVER_SPLIT,
            filters: [0; BLOSC2_MAX_FILTERS],
            ..Default::default()
        };
        let content = b"custom vlmetalayer compression params ".repeat(8);
        schunk
            .add_vlmetalayer_with_cparams("custom", &content, vl_cparams.clone())
            .unwrap();

        let frame = schunk.to_contiguous_frame().unwrap();
        let stored = first_vlmetalayer_cbuffer(&frame, schunk.cbytes as usize);
        let header = ChunkHeader::read(&stored).unwrap();
        assert_eq!(header.compcode(), BLOSC_LZ4);
        assert_eq!(header.filters, [0; BLOSC2_MAX_FILTERS]);
        assert_eq!(compress::decompress_chunk(&stored).unwrap(), content);

        let restored = Schunk::from_contiguous_frame(&frame).unwrap();
        assert_eq!(restored.vlmetalayer("custom"), Some(content.as_slice()));
        let reserialized = restored.to_contiguous_frame().unwrap();
        assert_eq!(
            first_vlmetalayer_cbuffer(&reserialized, restored.cbytes as usize),
            stored
        );

        let copied = schunk
            .copy_schunk_with_params(schunk.cparams.clone(), DParams::default())
            .unwrap();
        assert_eq!(copied.vlmetalayer("custom"), Some(content.as_slice()));
        let copied_frame = copied.to_contiguous_frame().unwrap();
        let copied_stored = first_vlmetalayer_cbuffer(&copied_frame, copied.cbytes as usize);
        let copied_header = ChunkHeader::read(&copied_stored).unwrap();
        assert_eq!(copied_header.compcode(), BLOSC_BLOSCLZ);
        assert_eq!(copied_header.filters[BLOSC2_MAX_FILTERS - 1], BLOSC_SHUFFLE);
        assert_eq!(compress::decompress_chunk(&copied_stored).unwrap(), content);

        let updated = b"updated custom vlmetalayer compression params ".repeat(8);
        let mut changed = restored;
        changed
            .update_vlmetalayer_with_cparams("custom", &updated, vl_cparams)
            .unwrap();
        let changed_frame = changed.to_contiguous_frame().unwrap();
        let changed_stored = first_vlmetalayer_cbuffer(&changed_frame, changed.cbytes as usize);
        let changed_header = ChunkHeader::read(&changed_stored).unwrap();
        assert_eq!(changed_header.compcode(), BLOSC_LZ4);
        assert_eq!(changed_header.filters, [0; BLOSC2_MAX_FILTERS]);
        assert_eq!(
            compress::decompress_chunk(&changed_stored).unwrap(),
            updated
        );
    }

    #[test]
    fn test_schunk_vlmetalayers_reject_invalid_inputs() {
        let mut schunk = Schunk::new(CParams::default(), DParams::default());

        schunk.add_vlmetalayer("", b"data").unwrap();
        assert_eq!(schunk.vlmetalayer(""), Some(&b"data"[..]));
        assert!(schunk.add_vlmetalayer(&"x".repeat(32), b"data").is_err());
        assert!(schunk.update_vlmetalayer("missing", b"data").is_err());
    }

    #[test]
    fn test_to_buffer_contains_metalayer_changes() {
        let mut schunk = schunk_with_typesize(1);
        schunk.add_metalayer("fixed", b"old").unwrap();
        schunk.append_buffer(&mixed_data(4000)).unwrap();
        let frame = schunk.to_contiguous_frame().unwrap();
        let changes: [fn(&mut Schunk); 3] = [
            |s| s.add_vlmetalayer("vl", b"new").unwrap(),
            |s| s.update_metalayer("fixed", b"new").unwrap(),
            |s| s.metalayers[0].content = b"new".to_vec(),
        ];
        for change in changes {
            let mut owned = Schunk::from_owned_contiguous_frame(frame.clone()).unwrap();
            let (_, buffer, needs_free) = blosc2_schunk_to_buffer(&owned);
            assert_eq!((&buffer.unwrap()[..], needs_free), (&frame[..], false));
            change(&mut owned);
            let (len, buffer, _) = blosc2_schunk_to_buffer(&owned);
            let buffer = buffer.unwrap();
            assert_eq!(len, buffer.len() as i64);
            let reopened = Schunk::from_contiguous_frame(&buffer).unwrap();
            assert_eq!(reopened.metalayers, owned.metalayers);
            assert_eq!(reopened.vlmetalayers, owned.vlmetalayers);
            assert_ne!(
                (&reopened.metalayers, &reopened.vlmetalayers),
                (&schunk.metalayers, &schunk.vlmetalayers)
            );
            assert_eq!(reopened.decompress_all().unwrap(), mixed_data(4000));
        }
    }

    #[test]
    fn test_vlmetalayer_index_limit_is_an_error() {
        // The index has 6 fixed bytes and 6 bytes plus the name per layer, and
        // its size is a 16-bit number.
        for (last_name, fits) in [(20, true), (21, false)] {
            let mut schunk = schunk_with_typesize(1);
            schunk.append_buffer(&mixed_data(100)).unwrap();
            let count = (65535 - 6) / 37 - 1;
            for idx in 0..count {
                schunk.vlmetalayers.push(Metalayer {
                    name: format!("{idx:031}"),
                    content: b"v".to_vec(),
                });
                schunk.vlmetalayer_encoded.push(None);
            }
            let left = 65535 - 6 - count * 37;
            schunk
                .add_vlmetalayer(&"a".repeat(left - 6 - 20 - 6), b"v")
                .unwrap();
            let name = "b".repeat(last_name);
            assert_eq!(schunk.add_vlmetalayer(&name, b"v").is_ok(), fits);
            let frame = schunk.to_contiguous_frame().unwrap();
            let reopened = Schunk::from_contiguous_frame(&frame).unwrap();
            assert_eq!(reopened.vlmetalayers.len(), count + 1 + usize::from(fits));
        }
    }

    #[test]
    fn test_vlmetalayer_name_index_overflow_is_an_error() {
        let mut schunk = schunk_with_typesize(1);
        let mut c_style = schunk_with_typesize(1);
        let mut added = 0;
        while schunk.add_vlmetalayer(&format!("{added:031}"), b"").is_ok() {
            assert!(c_style.vlmeta_add_c(&format!("{added:031}"), b"") >= 0);
            added += 1;
        }
        assert_eq!(added, (u16::MAX as usize - 3) / 37);
        assert!(c_style.vlmeta_add_c(&format!("{added:031}"), b"") < 0);
        let restored =
            Schunk::from_contiguous_frame(&schunk.to_contiguous_frame().unwrap()).unwrap();
        assert_eq!(restored.vlmetalayers.len(), added);
    }

    #[test]
    fn test_metalayer_change_refreshes_cbytes_after_contiguous_delete() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cbytes.b2frame");
        let mut schunk = schunk_with_typesize(1);
        schunk.append_buffer(&mixed_data(4000)).unwrap();
        schunk.append_buffer(&mixed_data(4000)).unwrap();
        schunk.to_file(path.to_str().unwrap()).unwrap();
        let mut opened = Schunk::open(path.to_str().unwrap()).unwrap();
        opened.delete_chunk(0).unwrap();
        opened.add_vlmetalayer("vl", b"x").unwrap();
        let reopened = Schunk::open(path.to_str().unwrap()).unwrap();
        assert_eq!(opened.cbytes, reopened.cbytes);
    }

    #[test]
    fn test_copying_vlmetalayers_looks_at_each_a_few_times() {
        let mut schunk = schunk_with_typesize(1);
        for idx in 0..200 {
            let name = format!("layer{idx}");
            schunk.add_vlmetalayer(&name, &mixed_data(100)).unwrap();
        }
        let frame = schunk.to_contiguous_frame().unwrap();
        let schunk = Schunk::from_contiguous_frame(&frame).unwrap();
        let mut copy = schunk_with_typesize(1);
        VLMETA_HASHES.set(0);
        schunk.copy_vlmetalayers_to(&mut copy).unwrap();
        assert!(VLMETA_HASHES.get() <= 600, "{}", VLMETA_HASHES.get());
        assert_eq!(copy.vlmetalayers, schunk.vlmetalayers);

        // Layers that were edited directly have no encoded content yet.
        let mut edited = schunk.clone();
        edited.vlmetalayers[3].content = mixed_data(50);
        let mut copy = schunk_with_typesize(1);
        edited.copy_vlmetalayers_to(&mut copy).unwrap();
        let reopened = Schunk::from_contiguous_frame(&copy.to_contiguous_frame().unwrap()).unwrap();
        assert_eq!(reopened.vlmetalayers, edited.vlmetalayers);
        edited.vlmetalayers[3].name = "layer0".to_string();
        edited.vlmetalayer_encoded[3] = None;
        let mut copy = schunk_with_typesize(1);
        assert!(edited.copy_vlmetalayers_to(&mut copy).is_err());
    }
}
