use pyo3::{
    exceptions::{PyOSError, PyValueError},
    prelude::*,
};
use std::time::Duration;

#[pyclass(frozen)]
struct HttpTransport {
    agent: ureq::Agent,
}

#[pymethods]
impl HttpTransport {
    #[new]
    fn new() -> Self {
        let config = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .max_redirects(0)
            .timeout_global(Some(Duration::from_secs(5)))
            .build();
        Self {
            agent: config.into(),
        }
    }

    #[pyo3(signature = (method, url, body=None))]
    fn request(
        &self,
        py: Python<'_>,
        method: &str,
        url: &str,
        body: Option<String>,
    ) -> PyResult<(u16, String)> {
        if !url.starts_with("http://") {
            return Err(PyValueError::new_err(
                "native transport requires an http:// Knight daemon URL",
            ));
        }
        py.detach(|| {
            let result = match (method, body) {
                ("GET", None) => self.agent.get(url).call(),
                ("DELETE", None) => self.agent.delete(url).call(),
                ("POST", Some(json)) => self
                    .agent
                    .post(url)
                    .header("Content-Type", "application/json")
                    .send(json),
                _ => return Err(PyValueError::new_err("unsupported Knight request")),
            };
            let mut response = result.map_err(|e| PyOSError::new_err(e.to_string()))?;
            let status = response.status().as_u16();
            let data = response
                .body_mut()
                .with_config()
                .limit(2 * 1024 * 1024)
                .read_to_string()
                .map_err(|e| PyOSError::new_err(e.to_string()))?;
            Ok((status, data))
        })
    }
}

#[pymodule]
fn knight_native(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<HttpTransport>()
}
