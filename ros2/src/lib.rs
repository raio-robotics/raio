//! ROS 2 topics as inputs of raio nodes (prototype, specs/004 P0).
//!
//! A [`RosInput`] subscribes to a topic and sends each message to a raio
//! [`Action`](raio::app::Action) as a physical event, with its serialized bytes. The middleware
//! calls back from its own thread when a message arrives, and a task of the input's own on the
//! node takes it, so a message wakes one sleeping thread, the node's, as in rclcpp. No Python
//! runs and the message never leaves the node's process. Any installed message type works: the
//! type support is loaded by name, and the bytes are the ROS wire format (CDR).
//!
//! A message is taken into one of a few buffers that ROS reuses, and the node borrows that
//! buffer until it drops the message, so the bytes are never copied. If the node holds every
//! buffer, the next message is copied instead.

use std::ffi::{CString, c_char, c_int, c_void};
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Poll, Waker};
use std::thread::JoinHandle;
use std::time::Duration;

use raio::app::ActionHandle;
use raio::node::Node;

unsafe extern "C" {
    fn raio_ros_open(
        node: *const c_char,
        topic: *const c_char,
        message_type: *const c_char,
        depth: usize,
        reliable: c_int,
        error: *mut c_char,
        size: usize,
    ) -> *mut c_void;
    fn raio_ros_take(
        subscription: *mut c_void,
        timeout_ns: i64,
        slot: *mut c_int,
        data: *mut *const u8,
        length: *mut usize,
        error: *mut c_char,
        size: usize,
    ) -> c_int;
    fn raio_ros_release(subscription: *mut c_void, slot: c_int);
    fn raio_ros_interrupt(subscription: *mut c_void);
    fn raio_ros_close(subscription: *mut c_void);
    fn raio_ros_on_message(
        subscription: *mut c_void,
        callback: Option<unsafe extern "C" fn(*const c_void, usize)>,
        user_data: *const c_void,
        error: *mut c_char,
        size: usize,
    ) -> c_int;
}

/// A message as ROS delivered it.
pub struct RosMessage {
    bytes: Bytes,
    /// When the subscription took the message, in `CLOCK_MONOTONIC` nanoseconds.
    pub taken_ns: i64,
    /// When the input sent it to the node, after copying it if it was copied.
    pub sent_ns: i64,
}

impl RosMessage {
    /// The serialized message (CDR), as on the wire.
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// True if the message borrows a ROS buffer, false if it was copied.
    pub fn is_loaned(&self) -> bool {
        matches!(self.bytes, Bytes::Loaned(_))
    }
}

enum Bytes {
    Loaned(Loan),
    Copied(Vec<u8>),
}

impl Deref for Bytes {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        match self {
            Bytes::Loaned(loan) => loan,
            Bytes::Copied(bytes) => bytes,
        }
    }
}

/// A message buffer that the subscription lent; dropping it gives the buffer back.
pub struct Loan {
    subscription: Arc<Handle>,
    slot: c_int,
    data: *const u8,
    length: usize,
}

// SAFETY: The buffer is not written while it is on loan, and its release is atomic.
unsafe impl Send for Loan {}

impl Deref for Loan {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        // SAFETY: The buffer holds `length` bytes and stays unchanged until the loan is dropped;
        // `subscription` keeps it allocated.
        unsafe { std::slice::from_raw_parts(self.data, self.length) }
    }
}

impl Drop for Loan {
    fn drop(&mut self) {
        // SAFETY: The slot was lent by this subscription and is released once.
        unsafe { raio_ros_release(self.subscription.raw, self.slot) }
    }
}

/// What a take returns: a loaned buffer, or a scratch buffer that the next take overwrites.
pub enum Taken<'a> {
    Loaned(Loan),
    Scratch(&'a [u8]),
}

/// The quality of service of a subscription.
#[derive(Clone, Copy, Debug)]
pub struct Qos {
    pub depth: usize,
    pub reliable: bool,
}

impl Default for Qos {
    /// Reliable, keeping the last 10 messages: the rclpy default for `create_subscription(.., 10)`.
    fn default() -> Self {
        Self {
            depth: 10,
            reliable: true,
        }
    }
}

/// An open subscription, closed once the subscription and every loan are gone.
struct Handle {
    raw: *mut c_void,
    /// What the middleware's callback uses, if one is set. It lives as long as the subscription
    /// so that a call still running when the callback is cleared finds it.
    signal: OnceLock<Arc<Signal>>,
}

// SAFETY: One thread takes at a time (the `Subscription`'s owner, the input's thread or its
// task on the node); loans only release, which the shim makes atomic.
unsafe impl Send for Handle {}
unsafe impl Sync for Handle {}

impl Drop for Handle {
    fn drop(&mut self) {
        // SAFETY: The handle came from raio_ros_open, and nothing uses it any more. Closing it
        // ends the middleware's calls before `signal` is dropped.
        unsafe { raio_ros_close(self.raw) }
    }
}

/// A subscription that takes serialized messages.
pub struct Subscription(Arc<Handle>);

const ERROR_SIZE: usize = 512;

fn error_text(buffer: &[c_char]) -> String {
    // SAFETY: The shim writes a NUL-terminated string into the buffer.
    unsafe { std::ffi::CStr::from_ptr(buffer.as_ptr()) }
        .to_string_lossy()
        .into_owned()
}

impl Subscription {
    /// Subscribe to a topic of a type such as `sensor_msgs/msg/Image`.
    pub fn open(node: &str, topic: &str, message_type: &str, qos: Qos) -> Result<Self, String> {
        let text = |s: &str| CString::new(s).map_err(|e| e.to_string());
        let (node, topic, message_type) = (text(node)?, text(topic)?, text(message_type)?);
        let mut error = [0 as c_char; ERROR_SIZE];
        // SAFETY: The strings outlive the call; the error buffer has the size passed.
        let handle = unsafe {
            let (n, t, m) = (node.as_ptr(), topic.as_ptr(), message_type.as_ptr());
            raio_ros_open(
                n,
                t,
                m,
                qos.depth,
                qos.reliable as c_int,
                error.as_mut_ptr(),
                ERROR_SIZE,
            )
        };
        if handle.is_null() {
            return Err(error_text(&error));
        }
        Ok(Self(Arc::new(Handle {
            raw: handle,
            signal: OnceLock::new(),
        })))
    }

    /// Take the next message, waiting up to `timeout`, or not at all if it is zero.
    pub fn take(&mut self, timeout: Duration) -> Result<Option<Taken<'_>>, String> {
        // SAFETY: `&mut self` makes this the only take.
        unsafe { take(&self.0, timeout) }
    }
}

/// Take a message from `subscription`.
///
/// # Safety
///
/// No other take may run at the same time, and the scratch slice must be dropped before the
/// next take.
unsafe fn take(subscription: &Arc<Handle>, timeout: Duration) -> Result<Option<Taken<'_>>, String> {
    let (mut slot, mut data, mut length) = (0, std::ptr::null(), 0);
    let mut error = [0 as c_char; ERROR_SIZE];
    let timeout = i64::try_from(timeout.as_nanos()).unwrap_or(i64::MAX);
    // SAFETY: The subscription is open; the out-pointers and error buffer are valid.
    let taken = unsafe {
        raio_ros_take(
            subscription.raw,
            timeout,
            &mut slot,
            &mut data,
            &mut length,
            error.as_mut_ptr(),
            ERROR_SIZE,
        )
    };
    match (taken, slot) {
        (1, -1) => {
            // SAFETY: The scratch buffer holds `length` bytes until the next take, which the
            // caller does not start while the slice lives.
            Ok(Some(Taken::Scratch(unsafe {
                std::slice::from_raw_parts(data, length)
            })))
        }
        (1, slot) => Ok(Some(Taken::Loaned(Loan {
            subscription: subscription.clone(),
            slot,
            data,
            length,
        }))),
        (0, _) => Ok(None),
        _ => Err(error_text(&error)),
    }
}

/// `CLOCK_MONOTONIC`, the clock of Python's `time.perf_counter_ns` on Linux.
pub fn monotonic_ns() -> i64 {
    let mut now = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: clock_gettime writes the timespec it is given.
    unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut now) };
    now.tv_sec * 1_000_000_000 + now.tv_nsec
}

/// How an input hands messages to its node.
#[derive(Clone, Copy, Debug)]
pub struct Options {
    pub qos: Qos,
    /// Lend ROS buffers to the node; false copies every message, as P0 did.
    pub loan: bool,
    /// Have the middleware call back and take on the node's thread; false takes on a thread of
    /// the input's own, which the message must wake first, as P0 did. Middleware without the
    /// callback uses that thread either way.
    pub callback: bool,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            qos: Qos::default(),
            loan: true,
            callback: true,
        }
    }
}

/// Where messages go, until the input stops.
struct Delivery {
    action: ActionHandle<RosMessage>,
    loan: bool,
}

impl Delivery {
    /// Send a taken message to the node.
    fn send(&self, taken: Taken<'_>) {
        let taken_ns = monotonic_ns();
        let bytes = match taken {
            Taken::Loaned(loan) if self.loan => Bytes::Loaned(loan),
            Taken::Loaned(loan) => Bytes::Copied(loan.to_vec()),
            Taken::Scratch(bytes) => Bytes::Copied(bytes.to_vec()),
        };
        let sent_ns = monotonic_ns();
        self.action.send(RosMessage {
            bytes,
            taken_ns,
            sent_ns,
        });
    }

    /// Take and send every message there is, without waiting.
    ///
    /// # Safety
    ///
    /// No other take of `subscription` may run at the same time.
    unsafe fn drain(&self, subscription: &Arc<Handle>) -> Result<(), String> {
        // SAFETY: The caller makes this the only take; each scratch slice is copied by `send`
        // before the next take.
        while let Some(taken) = unsafe { take(subscription, Duration::ZERO) }? {
            self.send(taken);
        }
        Ok(())
    }
}

/// How the middleware's callback tells the input's task on the node that messages arrived.
///
/// The callback must not take: some middleware (rmw_zenoh) calls it while holding the lock that
/// a take needs. So it only sets a flag and wakes the task, which takes on the node's thread.
#[derive(Default)]
struct Signal {
    arrived: AtomicBool,
    stopped: AtomicBool,
    waker: Mutex<Option<Waker>>,
    error: Mutex<Option<String>>,
}

impl Signal {
    fn wake(&self) {
        if let Some(waker) = self.waker.lock().unwrap_or_else(|e| e.into_inner()).take() {
            waker.wake();
        }
    }

    /// Wait until messages arrive (true) or the input stops (false).
    async fn next(&self) -> bool {
        std::future::poll_fn(|cx| {
            if self.stopped.load(Ordering::Acquire) {
                return Poll::Ready(false);
            }
            *self.waker.lock().unwrap_or_else(|e| e.into_inner()) = Some(cx.waker().clone());
            match self.arrived.swap(false, Ordering::AcqRel) {
                true => Poll::Ready(true),
                false => Poll::Pending,
            }
        })
        .await
    }
}

/// Called by the middleware, from its own thread, when messages arrive.
unsafe extern "C" fn on_message(user_data: *const c_void, _count: usize) {
    // SAFETY: `user_data` is the `Signal` held by the subscription's handle, which outlives
    // every call because closing the subscription ends them before the handle is dropped.
    let signal = unsafe { &*(user_data as *const Signal) };
    signal.arrived.store(true, Ordering::Release);
    signal.wake();
}

/// A topic that feeds an action of a node until the input is dropped.
pub struct RosInput {
    taker: Taker,
}

enum Taker {
    /// The middleware calls back and a task on the node takes.
    Callback(Arc<Handle>),
    Thread {
        stop: Arc<AtomicBool>,
        /// Interrupts the thread's waiting take, so that stopping does not wait for it.
        subscription: Arc<Handle>,
        thread: Option<JoinHandle<Result<(), String>>>,
    },
    Stopped,
}

impl RosInput {
    /// Subscribe and send every message to `action`, which belongs to `node`.
    ///
    /// The middleware calls back when messages arrive, and a task of the input's own on `node`
    /// takes them, so a message wakes only the node's thread. Middleware without the callback,
    /// or `Options::callback` false, uses a thread of the input's own instead. The subscription
    /// is opened before this returns, so an error surfaces here.
    pub fn start(
        node: &Node,
        topic: &str,
        message_type: &str,
        options: Options,
        action: ActionHandle<RosMessage>,
    ) -> Result<Self, String> {
        let node_name = format!("raio_{}", std::process::id());
        let subscription = Subscription::open(&node_name, topic, message_type, options.qos)?;
        let delivery = Delivery {
            action,
            loan: options.loan,
        };
        if options.callback && Self::call_back(&subscription)? {
            let (handle, signal) = (subscription.0.clone(), Self::signal(&subscription));
            node.spawn(async move {
                while signal.next().await {
                    // SAFETY: This task is the subscription's only taker.
                    if let Err(error) = unsafe { delivery.drain(&handle) } {
                        // Stop, so that the node sees the action close, and keep the error.
                        signal.error.lock().unwrap().get_or_insert(error);
                        break;
                    }
                }
            });
            return Ok(Self {
                taker: Taker::Callback(subscription.0),
            });
        }
        Ok(Self {
            taker: Self::thread(subscription, delivery),
        })
    }

    fn signal(subscription: &Subscription) -> Arc<Signal> {
        subscription.0.signal.get_or_init(Default::default).clone()
    }

    /// Have the middleware call back; false if it cannot.
    fn call_back(subscription: &Subscription) -> Result<bool, String> {
        let signal = Self::signal(subscription);
        let mut error = [0 as c_char; ERROR_SIZE];
        // SAFETY: The subscription is open, and the handle holds `signal` as long as it is.
        let set = unsafe {
            raio_ros_on_message(
                subscription.0.raw,
                Some(on_message),
                Arc::as_ptr(&signal) as *const c_void,
                error.as_mut_ptr(),
                ERROR_SIZE,
            )
        };
        match set {
            1 => Ok(true),
            0 => Ok(false),
            _ => Err(error_text(&error)),
        }
    }

    fn thread(mut subscription: Subscription, delivery: Delivery) -> Taker {
        let stop = Arc::new(AtomicBool::new(false));
        let stopped = stop.clone();
        let handle = subscription.0.clone();
        let thread = std::thread::spawn(move || {
            while !stopped.load(Ordering::Relaxed) {
                if let Some(taken) = subscription.take(Duration::from_millis(100))? {
                    delivery.send(taken);
                }
            }
            Ok(())
        });
        Taker::Thread {
            stop,
            subscription: handle,
            thread: Some(thread),
        }
    }

    /// True if the middleware calls back, false if a thread of the input's own takes.
    pub fn uses_callback(&self) -> bool {
        matches!(self.taker, Taker::Callback(_))
    }

    /// Stop taking messages and return the first error, if any.
    pub fn stop(mut self) -> Result<(), String> {
        self.finish()
    }

    fn finish(&mut self) -> Result<(), String> {
        match std::mem::replace(&mut self.taker, Taker::Stopped) {
            Taker::Callback(handle) => {
                let mut error = [0 as c_char; ERROR_SIZE];
                // SAFETY: The subscription is open. A call still running only wakes the task.
                unsafe {
                    raio_ros_on_message(
                        handle.raw,
                        None,
                        std::ptr::null(),
                        error.as_mut_ptr(),
                        ERROR_SIZE,
                    )
                };
                let signal = handle.signal.get().expect("the callback was set");
                // The task ends, and drops the action handle, when the node next runs it.
                signal.stopped.store(true, Ordering::Release);
                signal.wake();
                let error = signal
                    .error
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .take();
                error.map_or(Ok(()), Err)
            }
            Taker::Thread {
                stop,
                subscription,
                mut thread,
            } => {
                stop.store(true, Ordering::Relaxed);
                // SAFETY: The subscription is open; interrupting is safe from any thread.
                unsafe { raio_ros_interrupt(subscription.raw) };
                match thread.take() {
                    Some(thread) => thread
                        .join()
                        .map_err(|_| "the ROS thread panicked".to_string())?,
                    None => Ok(()),
                }
            }
            Taker::Stopped => Ok(()),
        }
    }
}

impl Drop for RosInput {
    fn drop(&mut self) {
        let _ = self.finish();
    }
}
