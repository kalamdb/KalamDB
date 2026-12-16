use std::sync::Arc;

use kalam_client::SyncSubscription;
use pyo3::{exceptions::PyStopAsyncIteration, prelude::*};
use tokio::sync::{watch, Mutex};

use super::{serde_json_value_to_py, to_py_err};

/// Pull one JSON frame at a time. Only the ready page includes a checkpoint.
#[pyclass]
pub(super) struct SyncEvents {
    inner: Arc<Mutex<Option<SyncSubscription>>>,
    closed: watch::Sender<bool>,
}

impl SyncEvents {
    pub(super) fn new(stream: SyncSubscription) -> Self {
        Self {
            inner: Arc::new(Mutex::new(Some(stream))),
            closed: watch::channel(false).0,
        }
    }
}

#[pymethods]
impl SyncEvents {
    fn next<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let inner = self.inner.clone();
        let mut closed = self.closed.subscribe();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let mut guard = inner.lock().await;
            let stream = guard.as_mut().ok_or_else(|| PyStopAsyncIteration::new_err(""))?;
            let frame = tokio::select! {
                _ = closed.wait_for(|state| *state) => return Err(PyStopAsyncIteration::new_err("")),
                result = stream.next() => result.map_err(to_py_err)?,
            };
            Python::attach(|py| serde_json_value_to_py(py, &frame))
        })
    }

    fn __aiter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __anext__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.next(py)
    }

    fn close<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.closed.send_replace(true);
        let inner = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            if let Some(stream) = inner.lock().await.take() {
                stream.close().await.map_err(to_py_err)?;
            }
            Ok(())
        })
    }
}
