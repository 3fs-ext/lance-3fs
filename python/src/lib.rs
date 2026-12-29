// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

#![allow(unsafe_op_in_unsafe_fn)]

use std::sync::Arc;

use hf3fs_usrbio_sys::{
    DlopenRawUsrBio, MockRawUsrBio, NormalizedUsrBio, UsrBioSys, resolve_3fs_mount_point,
};
use lance_3fs::{ThreeFsConfig, ThreeFsStorageProvider};
use lance_io::storage::StorageProvider;
use pyo3::prelude::*;
use pyo3::types::{PyCapsule, PyDict};

include!(concat!(env!("OUT_DIR"), "/capsule_meta.rs"));

#[pyfunction]
fn expected_lance_version() -> &'static str {
    LANCE_UPSTREAM_VERSION
}

fn statvfs_avail() -> Option<u64> {
    let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::statvfs(c"/dev/shm".as_ptr(), &mut st) };
    (rc == 0).then(|| (st.f_bavail as u64).saturating_mul(st.f_frsize as u64))
}

fn rlimit_nofile() -> Option<u64> {
    let mut rl = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    let rc = unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut rl) };
    (rc == 0).then_some(rl.rlim_cur)
}

#[pyfunction]
#[pyo3(signature = (path=None, lib_path=None))]
fn probe_environment<'py>(
    py: Python<'py>,
    path: Option<String>,
    lib_path: Option<String>,
) -> PyResult<Bound<'py, PyDict>> {
    let dict = PyDict::new(py);
    dict.set_item("expected_lance_version", LANCE_UPSTREAM_VERSION)?;
    let lib_path_buf = lib_path.map(std::path::PathBuf::from);
    let (lib_loaded, lib_error, abi_generation) =
        match DlopenRawUsrBio::load(lib_path_buf.as_deref()) {
            Ok(lib) => (true, None, Some(lib.abi_generation().as_str())),
            Err(e) => (false, Some(e.to_string()), None),
        };
    dict.set_item("lib_loaded", lib_loaded)?;
    dict.set_item("lib_error", lib_error)?;
    dict.set_item("abi_generation", abi_generation)?;
    let mut path_on_3fs = None;
    let mut mount_point = None;
    if let Some(p) = path.as_deref() {
        path_on_3fs = Some(false);
        if let Ok(mp) = resolve_3fs_mount_point(std::path::Path::new(p)) {
            path_on_3fs = Some(true);
            mount_point = Some(mp.to_string_lossy().into_owned());
        }
    }
    dict.set_item("path_on_3fs", path_on_3fs)?;
    dict.set_item("mount_point", mount_point)?;
    dict.set_item("shm_avail_bytes", statvfs_avail().unwrap_or(0))?;
    dict.set_item("rlimit_nofile", rlimit_nofile().unwrap_or(0))?;
    let cfg = ThreeFsConfig::default();
    let cfg_dict = PyDict::new(py);
    cfg_dict.set_item("shards", cfg.shards)?;
    cfg_dict.set_item("iov_bytes", cfg.iov_bytes)?;
    cfg_dict.set_item("ior_entries", cfg.ior_entries)?;
    cfg_dict.set_item("reaper_poll_ms", cfg.reaper_poll_ms)?;
    dict.set_item("default_config", cfg_dict)?;
    Ok(dict)
}

#[pyclass(name = "_ThreeFsProvider", module = "_lance_3fs")]
struct PyThreeFsProvider {
    provider: Arc<dyn StorageProvider>,
}

#[pymethods]
impl PyThreeFsProvider {
    #[new]
    fn new(use_mock: bool) -> PyResult<Self> {
        let provider: Arc<dyn StorageProvider> = if use_mock {
            let raw = MockRawUsrBio::new();
            let sys: Arc<dyn UsrBioSys> = Arc::new(NormalizedUsrBio::new(raw));
            Arc::new(ThreeFsStorageProvider::with_mock(sys))
        } else {
            Arc::new(ThreeFsStorageProvider::new())
        };
        Ok(Self { provider })
    }

    fn to_lance_capsule<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyCapsule>> {
        let arc_provider: Arc<dyn StorageProvider> = Arc::clone(&self.provider);
        PyCapsule::new_with_value(py, arc_provider, PROVIDER_CAPSULE_NAME)
    }
}

#[pymodule]
fn _lance_3fs(py: Python<'_>, m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(expected_lance_version, m)?)?;
    m.add_function(wrap_pyfunction!(probe_environment, m)?)?;
    m.add_class::<PyThreeFsProvider>()?;
    let _ = py;
    Ok(())
}
