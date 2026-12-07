//! The `fencelog._fencelog` extension module. The `fencelog` package re-exports it, defines the
//! exceptions, and documents the API in `_fencelog.pyi`.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::StreamExt;
use object_store::ObjectStore;
use object_store::prefix::PrefixStore;
use pyo3::exceptions::{PyStopAsyncIteration, PyValueError};
use pyo3::prelude::*;
use pyo3::pybacked::PyBackedBytes;
use pyo3::types::PyBytes;
use pyo3_async_runtimes::tokio::future_into_py;
use tokio::sync::Mutex;
use url::Url;

pyo3::import_exception!(fencelog, FencedError);
pyo3::import_exception!(fencelog, TrimmedError);
pyo3::import_exception!(fencelog, CorruptError);
pyo3::import_exception!(fencelog, UnavailableError);
pyo3::import_exception!(fencelog, ContendedError);

#[pymodule]
mod _fencelog {
    #[pymodule_export]
    use super::{Log, Reader, Record, Store, Swept, Writer};

    #[pymodule_export]
    const MAX_RECORD_LEN: usize = fencelog::MAX_RECORD_LEN;
}

#[pyclass(frozen, module = "fencelog")]
struct Store(Arc<dyn ObjectStore>);

#[pymethods]
impl Store {
    #[new]
    #[pyo3(signature = (url, options = None))]
    fn new(url: &str, options: Option<HashMap<String, String>>) -> PyResult<Store> {
        let url = Url::parse(url).map_err(|error| PyValueError::new_err(error.to_string()))?;
        let from_env = std::env::vars().filter(|(key, _)| {
            ["AWS_", "GOOGLE_", "AZURE_"]
                .iter()
                .any(|prefix| key.starts_with(prefix))
        });
        let config = from_env.chain(options.unwrap_or_default());
        let (store, prefix) = object_store::parse_url_opts(&url, config)
            .map_err(|error| PyValueError::new_err(error.to_string()))?;
        Ok(Store(Arc::new(PrefixStore::new(store, prefix))))
    }
}

#[pyclass(frozen, module = "fencelog")]
struct Log(fencelog::Log);

#[pymethods]
impl Log {
    #[new]
    #[pyo3(signature = (
        store,
        path,
        *,
        request_timeout = None,
        max_pending_bytes = None,
        max_batch_bytes = None,
        linger = None,
        pipeline_depth = None,
        deletion_grace = None,
        compaction = true,
        max_poll_delay = None,
    ))]
    #[expect(clippy::too_many_arguments, reason = "Python keyword arguments")]
    fn new(
        store: &Store,
        path: &str,
        request_timeout: Option<f64>,
        max_pending_bytes: Option<usize>,
        max_batch_bytes: Option<usize>,
        linger: Option<f64>,
        pipeline_depth: Option<u32>,
        deletion_grace: Option<f64>,
        compaction: bool,
        max_poll_delay: Option<f64>,
    ) -> PyResult<Log> {
        let mut options = fencelog::Options::default();
        if let Some(timeout) = request_timeout {
            options.request_timeout = seconds(timeout)?;
        }
        if let Some(bytes) = max_pending_bytes {
            options.max_pending_bytes = bytes;
        }
        if let Some(bytes) = max_batch_bytes {
            options.writer.max_batch_bytes = bytes;
        }
        if let Some(linger) = linger {
            options.writer.linger = seconds(linger)?;
        }
        if let Some(depth) = pipeline_depth {
            options.writer.pipeline_depth = depth;
        }
        if let Some(grace) = deletion_grace {
            options.writer.deletion_grace = seconds(grace)?;
        }
        if !compaction {
            options.writer.compaction = None;
        }
        if let Some(delay) = max_poll_delay {
            options.reader.max_poll_delay = seconds(delay)?;
        }
        Ok(Log(fencelog::Log::new(Arc::clone(&store.0), path, options)))
    }

    fn writer<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let log = self.0.clone();
        future_into_py(py, async move {
            let writer = log.writer().await.map_err(to_py_err)?;
            Ok(Writer(Arc::new(writer)))
        })
    }

    fn read_from(&self, offset: u64) -> Reader {
        Reader(Arc::new(Mutex::new(self.0.read_from(offset))))
    }

    fn sweep<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let log = self.0.clone();
        future_into_py(py, async move {
            let swept = log.sweep().await.map_err(to_py_err)?;
            Ok(Swept {
                segments: swept.segments,
                chunks: swept.chunks,
            })
        })
    }
}

#[pyclass(frozen, module = "fencelog")]
struct Writer(Arc<fencelog::Writer>);

#[pymethods]
impl Writer {
    #[getter]
    fn epoch(&self) -> u64 {
        self.0.epoch()
    }

    #[getter]
    fn start_offset(&self) -> u64 {
        self.0.start_offset()
    }

    fn append<'py>(&self, py: Python<'py>, record: PyBackedBytes) -> PyResult<Bound<'py, PyAny>> {
        let writer = Arc::clone(&self.0);
        future_into_py(py, async move {
            writer
                .append(Bytes::from_owner(record))
                .await
                .map_err(to_py_err)
        })
    }

    fn trim_before<'py>(&self, py: Python<'py>, offset: u64) -> PyResult<Bound<'py, PyAny>> {
        let writer = Arc::clone(&self.0);
        future_into_py(py, async move {
            writer.trim_before(offset).await.map_err(to_py_err)
        })
    }
}

#[pyclass(frozen, module = "fencelog")]
struct Reader(Arc<Mutex<fencelog::Reader>>);

#[pymethods]
impl Reader {
    fn __aiter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    fn __anext__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let reader = Arc::clone(&self.0);
        future_into_py(py, async move {
            let record = match reader.lock().await.next().await {
                Some(record) => record.map_err(to_py_err)?,
                None => return Err(PyStopAsyncIteration::new_err(())),
            };
            Ok(Python::attach(|py| Record {
                offset: record.offset,
                data: PyBytes::new(py, &record.data).unbind(),
            }))
        })
    }
}

#[pyclass(frozen, get_all, module = "fencelog")]
struct Record {
    offset: u64,
    data: Py<PyBytes>,
}

#[pymethods]
impl Record {
    fn __repr__(&self, py: Python<'_>) -> PyResult<String> {
        let data = self.data.bind(py).repr()?;
        Ok(format!("Record(offset={}, data={data})", self.offset))
    }
}

#[pyclass(frozen, get_all, module = "fencelog")]
struct Swept {
    segments: u64,
    chunks: u64,
}

#[pymethods]
impl Swept {
    fn __repr__(&self) -> String {
        format!("Swept(segments={}, chunks={})", self.segments, self.chunks)
    }
}

fn seconds(value: f64) -> PyResult<Duration> {
    Duration::try_from_secs_f64(value).map_err(|error| PyValueError::new_err(error.to_string()))
}

fn to_py_err(error: fencelog::Error) -> PyErr {
    let message = error.to_string();
    match error {
        fencelog::Error::Fenced => FencedError::new_err(message),
        fencelog::Error::Trimmed { trim_before } => TrimmedError::new_err((message, trim_before)),
        fencelog::Error::Corrupt(_) => CorruptError::new_err(message),
        fencelog::Error::Unavailable(_) => UnavailableError::new_err(message),
        fencelog::Error::Contended => ContendedError::new_err(message),
        fencelog::Error::InvalidArgument(_) => PyValueError::new_err(message),
    }
}
