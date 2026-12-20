//! Shard-side routing fence for live rebalancing.
//!
//! With a Raft control plane, a coordinator sends every request to a shard with the catalog epoch
//! of its routing state in the `x-trajectdb-topology-epoch` header, `0` before its first catalog
//! sync. It reads that epoch before it routes the request, so the stamp is never newer than the
//! routing the request used.
//!
//! A fence holds a minimum epoch for one data directory. Once the fence is raised to `E`, a write
//! stamped with an epoch below `E` is refused with HTTP 409 and the error class `stale_route`: the
//! coordinator that sent it has not applied the routing change at `E`, so this shard may no longer
//! own the data. The caller decides what counts as a write; the HTTP router treats every stamped
//! request below the minimum as one unless it is a known read, and known reads are never
//! refused. A raise returns only after the new minimum is on disk, and after every tracked
//! request admitted with a lower stamp has finished or the requested wait has run out; the reply
//! says which.
//!
//! Requests without the header, requests to `/api/v1/internal/` and `/api/v1/admin/` routes, and
//! Multi-Raft log apply are never checked. A read-only store has no fence.

use std::collections::BTreeMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use crate::codec::json::{self, JsonValue};
use crate::error::{DbError, Result};
use crate::server::http::{HttpRequest, HttpResponse};

/// Request header carrying the catalog epoch of the coordinator's routing state.
pub const ROUTE_EPOCH_HEADER: &str = "x-trajectdb-topology-epoch";
/// Error class in the JSON body of a refused stale write.
pub const STALE_ROUTE_ERROR_CLASS: &str = "stale_route";
/// Internal admin route that raises the fence.
pub const ROUTE_FENCE_PATH: &str = "/api/v1/internal/shard/route_fence";
/// File in the data directory that holds the persisted minimum.
pub const ROUTE_FENCE_FILE: &str = "route_fence.json";
/// Wait used when a raise does not ask for one.
const DEFAULT_RAISE_WAIT: Duration = Duration::from_secs(10);
/// Longest wait a raise may ask for.
const MAX_RAISE_WAIT: Duration = Duration::from_secs(30);

#[derive(Default)]
struct FenceState {
    /// `None` until the persisted minimum is read on first use.
    min_epoch: Option<u64>,
    /// Tracked requests still running, by stamp.
    in_flight: BTreeMap<u64, usize>,
}

/// Minimum routing epoch for coordinator-stamped writes to one data directory.
pub struct RouteFence {
    path: Option<PathBuf>,
    state: Mutex<FenceState>,
    finished: Condvar,
}

/// Result of checking one stamped request.
pub enum Admission {
    /// Admitted and not tracked.
    Untracked,
    /// Admitted and tracked until this value is dropped.
    Tracked(AdmittedRequest),
    /// A write stamped below the minimum.
    Stale { min_epoch: u64 },
}

/// A tracked request. A raise waits for it while its stamp is below the new minimum.
pub struct AdmittedRequest {
    fence: Arc<RouteFence>,
    epoch: u64,
}

impl Drop for AdmittedRequest {
    fn drop(&mut self) {
        let mut st = self.fence.lock();
        if let Some(n) = st.in_flight.get_mut(&self.epoch) {
            if *n <= 1 {
                st.in_flight.remove(&self.epoch);
            } else {
                *n -= 1;
            }
        }
        drop(st);
        self.fence.finished.notify_all();
    }
}

impl RouteFence {
    /// A fence persisted at `path`. With `None` the fence is never raised and admits everything.
    pub fn new(path: Option<PathBuf>) -> Self {
        Self {
            path,
            state: Mutex::new(FenceState::default()),
            finished: Condvar::new(),
        }
    }

    /// Whether this store can hold a fence.
    pub fn is_supported(&self) -> bool {
        self.path.is_some()
    }

    fn lock(&self) -> MutexGuard<'_, FenceState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn loaded_min(&self, st: &mut FenceState) -> Result<u64> {
        if let Some(min) = st.min_epoch {
            return Ok(min);
        }
        let min = match &self.path {
            Some(path) => read_min_epoch(path)?,
            None => 0,
        };
        st.min_epoch = Some(min);
        Ok(min)
    }

    /// The minimum in force: 0 when no fence was ever raised.
    pub fn min_epoch(&self) -> Result<u64> {
        let mut st = self.lock();
        self.loaded_min(&mut st)
    }

    /// Check a request stamped with `epoch`. `is_write` runs only when the stamp is below the
    /// minimum, outside the fence lock. When `track` is set, an admitted request is counted until
    /// the returned value is dropped.
    pub fn admit(
        self: &Arc<Self>,
        epoch: u64,
        track: bool,
        is_write: &dyn Fn() -> bool,
    ) -> Result<Admission> {
        if self.path.is_none() {
            return Ok(Admission::Untracked);
        }
        let mut st = self.lock();
        let min = self.loaded_min(&mut st)?;
        if epoch < min {
            drop(st);
            if is_write() {
                return Ok(Admission::Stale { min_epoch: min });
            }
            st = self.lock();
        }
        if !track {
            return Ok(Admission::Untracked);
        }
        *st.in_flight.entry(epoch).or_insert(0) += 1;
        Ok(Admission::Tracked(AdmittedRequest {
            fence: Arc::clone(self),
            epoch,
        }))
    }

    /// Raise the minimum to `min_epoch`; a lower value leaves it unchanged. The new minimum is
    /// written and synced to disk before it takes effect. Then wait up to `max_wait` until no
    /// tracked request stamped below `min_epoch` is running. Returns the minimum in force and
    /// whether that wait finished.
    pub fn raise(&self, min_epoch: u64, max_wait: Duration) -> Result<(u64, bool)> {
        let Some(path) = self.path.as_deref() else {
            return Err(DbError::InvalidArgument(
                "route fences need a persistent data directory".into(),
            ));
        };
        let mut st = self.lock();
        let current = self.loaded_min(&mut st)?;
        let in_force = if min_epoch > current {
            // Admissions wait on the lock while the file is written, so no request is checked
            // against a minimum that is not yet durable.
            write_min_epoch(path, min_epoch)?;
            st.min_epoch = Some(min_epoch);
            min_epoch
        } else {
            current
        };
        let deadline = Instant::now() + max_wait;
        loop {
            if st.in_flight.range(..min_epoch).next().is_none() {
                return Ok((in_force, true));
            }
            let now = Instant::now();
            if now >= deadline {
                return Ok((in_force, false));
            }
            st = self
                .finished
                .wait_timeout(st, deadline - now)
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
    }
}

fn read_min_epoch(path: &Path) -> Result<u64> {
    let text = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(e) => return Err(e.into()),
    };
    json::parse(&text)?
        .get("min_route_epoch")
        .and_then(|v| v.as_u64())
        .ok_or_else(|| {
            DbError::Corruption(format!(
                "route fence file {} has no integer min_route_epoch",
                path.display()
            ))
        })
}

fn write_min_epoch(path: &Path, min_epoch: u64) -> Result<()> {
    let tmp = path.with_extension("json.tmp");
    {
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(format!("{{\"min_route_epoch\":{min_epoch}}}\n").as_bytes())?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, path)?;
    // A no-op on Windows; see `kernel_io::sync_dir`. A bare relative file name lives in the
    // current directory, so that directory is flushed.
    let dir = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    crate::storage::kernel_io::sync_dir(dir)?;
    Ok(())
}

/// The coordinator's stamp. A missing or malformed header counts as unstamped.
pub fn request_route_epoch(req: &HttpRequest) -> Option<u64> {
    req.headers.get(ROUTE_EPOCH_HEADER)?.trim().parse().ok()
}

/// Routes the fence never checks: rebalance internals and node administration.
pub fn is_exempt_path(path: &str) -> bool {
    path.starts_with("/api/v1/internal/") || path.starts_with("/api/v1/admin/")
}

/// Whether a raise waits for this request. Plain reads are not counted.
fn is_tracked_request(req: &HttpRequest) -> bool {
    match req.method.as_str() {
        "GET" | "HEAD" | "OPTIONS" => {
            let p = req.path.trim_end_matches('/');
            (p.is_empty() && !req.query.is_empty()) || p == "/api/v1/query"
        }
        _ => true,
    }
}

/// The JSON body of a refused stale write.
fn stale_route_response(epoch: u64, min_epoch: u64) -> HttpResponse {
    let mut m = BTreeMap::new();
    m.insert(
        "error".into(),
        JsonValue::String(format!(
            "stale route: this write was routed with catalog epoch {epoch}, and this shard accepts writes routed with epoch {min_epoch} or later; refresh the topology and retry"
        )),
    );
    m.insert(
        "error_class".into(),
        JsonValue::String(STALE_ROUTE_ERROR_CLASS.into()),
    );
    m.insert("min_route_epoch".into(), JsonValue::Int(min_epoch as i64));
    HttpResponse::json(409, JsonValue::Object(m).to_canonical_string())
        .with_header("Retry-After", "1")
}

/// Whether a shard reply body is a stale-route refusal.
pub fn is_stale_route_body(body: &[u8]) -> bool {
    let needle = format!(r#""error_class":"{STALE_ROUTE_ERROR_CLASS}""#);
    body.windows(needle.len()).any(|w| w == needle.as_bytes())
}

/// Check `req` against `fence` before it runs. Returns the value to hold while the request runs,
/// or the response that refuses it. `is_write` classifies the request; it runs only for a stamp
/// below the minimum, or when the persisted minimum cannot be read, in which case a write is
/// refused and a read is admitted.
pub fn admit_request(
    fence: &Arc<RouteFence>,
    req: &HttpRequest,
    is_write: &dyn Fn() -> bool,
) -> std::result::Result<Option<AdmittedRequest>, HttpResponse> {
    let Some(epoch) = request_route_epoch(req) else {
        return Ok(None);
    };
    if is_exempt_path(&req.path) {
        return Ok(None);
    }
    match fence.admit(epoch, is_tracked_request(req), is_write) {
        Ok(Admission::Untracked) => Ok(None),
        Ok(Admission::Tracked(admitted)) => Ok(Some(admitted)),
        Ok(Admission::Stale { min_epoch }) => Err(stale_route_response(epoch, min_epoch)),
        Err(e) if is_write() => Err(HttpResponse::error_json(
            503,
            &format!("route fence unavailable; refusing a stamped write: {e}"),
        )),
        Err(_) => Ok(None),
    }
}

/// `POST /api/v1/internal/shard/route_fence` with `{"min_route_epoch": E, "wait_ms": W}`. The
/// caller has already checked the principal and the store.
pub fn handle_route_fence(fence: &RouteFence, body: &[u8]) -> HttpResponse {
    if !fence.is_supported() {
        return HttpResponse::error_json(
            501,
            "route fences need a persistent data directory; this store is read-only",
        );
    }
    let Ok(text) = std::str::from_utf8(body) else {
        return HttpResponse::error_json(400, "route fence body must be UTF-8 JSON");
    };
    let Ok(v) = json::parse(text) else {
        return HttpResponse::error_json(400, "route fence body must be JSON");
    };
    let Some(min_epoch) = v
        .get("min_route_epoch")
        .and_then(|x| x.as_u64())
        .filter(|e| *e > 0)
    else {
        return HttpResponse::error_json(400, "route fence requires a positive integer min_route_epoch");
    };
    let wait = v
        .get("wait_ms")
        .and_then(|x| x.as_u64())
        .map(Duration::from_millis)
        .unwrap_or(DEFAULT_RAISE_WAIT)
        .min(MAX_RAISE_WAIT);
    match fence.raise(min_epoch, wait) {
        Ok((in_force, drained)) => {
            let mut m = BTreeMap::new();
            m.insert("min_route_epoch".into(), JsonValue::Int(in_force as i64));
            m.insert("drained".into(), JsonValue::Bool(drained));
            HttpResponse::json(200, JsonValue::Object(m).to_canonical_string())
        }
        Err(e) => HttpResponse::error_json(e.http_status(), &e.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;
    use std::thread;

    fn temp_fence(tag: &str) -> (PathBuf, Arc<RouteFence>) {
        let dir = std::env::temp_dir().join(format!(
            "route_fence_{tag}_{}_{:?}",
            std::process::id(),
            thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let fence = Arc::new(RouteFence::new(Some(dir.join(ROUTE_FENCE_FILE))));
        (dir, fence)
    }

    #[test]
    fn stale_write_is_refused_and_reads_and_fresh_writes_pass() {
        let (dir, fence) = temp_fence("stale");
        assert_eq!(fence.raise(7, Duration::ZERO).unwrap(), (7, true));

        let write = || true;
        let read = || false;
        assert!(matches!(
            fence.admit(6, true, &write).unwrap(),
            Admission::Stale { min_epoch: 7 }
        ));
        assert!(matches!(
            fence.admit(6, true, &read).unwrap(),
            Admission::Tracked(_)
        ));
        assert!(matches!(
            fence.admit(7, true, &write).unwrap(),
            Admission::Tracked(_)
        ));
        assert!(matches!(
            fence.admit(9, false, &write).unwrap(),
            Admission::Untracked
        ));
        // A lower raise never lowers the minimum.
        assert_eq!(fence.raise(3, Duration::ZERO).unwrap(), (7, true));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A coordinator that has not synced a catalog epoch yet stamps 0. An unfenced shard admits
    /// that stamp; a fenced one refuses it as stale.
    #[test]
    fn stamp_zero_passes_an_unfenced_shard_and_is_refused_by_a_fenced_one() {
        let (dir, fence) = temp_fence("zero");
        let write = || true;
        assert!(matches!(
            fence.admit(0, true, &write).unwrap(),
            Admission::Tracked(_)
        ));
        fence.raise(5, Duration::ZERO).unwrap();
        assert!(matches!(
            fence.admit(0, true, &write).unwrap(),
            Admission::Stale { min_epoch: 5 }
        ));
        let mut headers = std::collections::HashMap::new();
        headers.insert(ROUTE_EPOCH_HEADER.to_string(), "0".to_string());
        let req = HttpRequest {
            method: "POST".into(),
            path: "/api/v1/spans/batch".into(),
            query: String::new(),
            headers,
            body: b"[]".to_vec(),
        };
        let Err(refused) = admit_request(&fence, &req, &write) else {
            panic!("a stamp of 0 below the fence must be refused");
        };
        assert_eq!(refused.status, 409);
        assert!(is_stale_route_body(&refused.body));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn raised_minimum_survives_reopen() {
        let (dir, fence) = temp_fence("reopen");
        fence.raise(12, Duration::ZERO).unwrap();
        drop(fence);
        let reopened = Arc::new(RouteFence::new(Some(dir.join(ROUTE_FENCE_FILE))));
        assert_eq!(reopened.min_epoch().unwrap(), 12);
        let write = || true;
        assert!(matches!(
            reopened.admit(11, true, &write).unwrap(),
            Admission::Stale { min_epoch: 12 }
        ));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn raise_waits_for_lower_stamped_requests_only() {
        let (dir, fence) = temp_fence("drain");
        let write = || true;
        let Admission::Tracked(old) = fence.admit(4, true, &write).unwrap() else {
            panic!("a stamp at the minimum must be tracked");
        };
        let Admission::Tracked(newer) = fence.admit(5, true, &write).unwrap() else {
            panic!("a stamp at the minimum must be tracked");
        };
        // The request stamped 4 is still running: the raise to 5 cannot finish its wait.
        assert_eq!(fence.raise(5, Duration::from_millis(50)).unwrap(), (5, false));

        let raiser = Arc::clone(&fence);
        let (tx, rx) = mpsc::channel();
        let waiter = thread::spawn(move || {
            let res = raiser.raise(5, Duration::from_secs(10)).unwrap();
            tx.send(()).unwrap();
            res
        });
        assert!(
            rx.recv_timeout(Duration::from_millis(100)).is_err(),
            "the raise must wait while a lower-stamped request runs"
        );
        drop(old);
        assert_eq!(waiter.join().unwrap(), (5, true));
        // The request stamped 5 never held the raise to 5.
        drop(newer);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn store_without_fence_admits_everything_and_refuses_a_raise() {
        let fence = Arc::new(RouteFence::new(None));
        let write = || true;
        assert!(matches!(
            fence.admit(0, true, &write).unwrap(),
            Admission::Untracked
        ));
        assert!(fence.raise(3, Duration::ZERO).is_err());
        assert_eq!(handle_route_fence(&fence, br#"{"min_route_epoch":3}"#).status, 501);
    }

    #[test]
    fn route_fence_body_is_validated() {
        let (dir, fence) = temp_fence("body");
        assert_eq!(handle_route_fence(&fence, b"not json").status, 400);
        assert_eq!(handle_route_fence(&fence, br#"{"min_route_epoch":0}"#).status, 400);
        assert_eq!(handle_route_fence(&fence, br#"{}"#).status, 400);
        let ok = handle_route_fence(&fence, br#"{"min_route_epoch":5,"wait_ms":0}"#);
        assert_eq!(ok.status, 200);
        assert_eq!(fence.min_epoch().unwrap(), 5);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn stale_response_carries_the_error_class() {
        let resp = stale_route_response(3, 8);
        assert_eq!(resp.status, 409);
        assert!(is_stale_route_body(&resp.body));
        assert!(!is_stale_route_body(br#"{"error":"conflict"}"#));
    }

    #[test]
    fn corrupt_fence_file_is_an_error_not_a_zero_minimum() {
        let (dir, fence) = temp_fence("corrupt");
        std::fs::write(dir.join(ROUTE_FENCE_FILE), b"{").unwrap();
        let write = || true;
        assert!(fence.admit(1, true, &write).is_err());
        assert!(fence.min_epoch().is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
