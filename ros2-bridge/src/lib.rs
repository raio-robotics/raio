//! ROS 2 topics as inputs and outputs of raio nodes (prototype).
//!
//! A [`RosInput`] subscribes to a topic and sends each message to a raio
//! [`Action`](raio::app::Action) as a physical event, with its serialized bytes. The middleware
//! calls back from its own thread when a message arrives, and a task of the input's own on the
//! node takes it, so a message wakes one sleeping thread, the node's. No Python
//! runs and the message never leaves the node's process. Any installed message type works: the
//! type support is loaded by name, and the bytes are the ROS wire format (CDR).
//!
//! A message is taken into one of a few buffers that ROS reuses, and the node borrows that
//! buffer until it drops the message, so the bytes are never copied. If the node holds every
//! buffer, the next message is copied instead.
//!
//! A [`RosOutput`] publishes serialized messages from a node to a ROS 2 topic. Inputs and outputs
//! of one process share one ROS node.

use std::ffi::{CString, c_char, c_int, c_void};
use std::ops::Deref;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Poll, Waker};
use std::thread::JoinHandle;
use std::time::Duration;

use raio::app::ActionHandle;
use raio::node::Node;
use raio::serializer::{Payload, Serializer};

unsafe extern "C" {
    fn raio_ros_open(
        node: *const c_char,
        topic: *const c_char,
        message_type: *const c_char,
        depth: usize,
        reliable: c_int,
        transient_local: c_int,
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
    fn raio_ros_publisher_open(
        node: *const c_char,
        topic: *const c_char,
        message_type: *const c_char,
        depth: usize,
        reliable: c_int,
        transient_local: c_int,
        error: *mut c_char,
        size: usize,
    ) -> *mut c_void;
    fn raio_ros_publish(
        publisher: *mut c_void,
        data: *const u8,
        length: usize,
        error: *mut c_char,
        size: usize,
    ) -> c_int;
    fn raio_ros_subscribers(publisher: *mut c_void) -> std::ffi::c_long;
    fn raio_ros_wait_for_acked(
        publisher: *mut c_void,
        timeout_ns: i64,
        error: *mut c_char,
        size: usize,
    ) -> c_int;
    fn raio_ros_publisher_close(publisher: *mut c_void);
}

/// A message as ROS delivered it.
pub struct RosMessage {
    message_bytes: MessageBytes,
    /// When the subscription took the message, in `CLOCK_MONOTONIC` nanoseconds.
    pub taken_ns: i64,
    /// When the input sent it to the node, after copying it if it was copied.
    pub sent_ns: i64,
}

impl RosMessage {
    /// The serialized message (CDR), as on the wire.
    pub fn bytes(&self) -> &[u8] {
        &self.message_bytes
    }

    /// True if the message borrows a ROS buffer, false if it was copied.
    pub fn is_loaned(&self) -> bool {
        matches!(self.message_bytes, MessageBytes::Loaned(_))
    }
}

/// A node's plugins, such as a recorder, store a message as its CDR bytes.
impl Payload for RosMessage {
    fn default_serializer() -> Rc<dyn Serializer<Self>> {
        Rc::new(CdrSerializer)
    }
}

/// Converts a ROS message to and from its CDR bytes, as on the wire. A message made from bytes
/// holds a copy of them, and 0 as the times when it was taken and sent, since no subscription
/// took it.
pub struct CdrSerializer;

impl Serializer<RosMessage> for CdrSerializer {
    fn serialize(&self, message: &RosMessage) -> Vec<u8> {
        message.bytes().to_vec()
    }

    fn deserialize(&self, cdr: &[u8]) -> RosMessage {
        RosMessage {
            message_bytes: MessageBytes::Copied(cdr.to_vec()),
            taken_ns: 0,
            sent_ns: 0,
        }
    }
}

enum MessageBytes {
    Loaned(RosBufferLoan),
    Copied(Vec<u8>),
}

impl Deref for MessageBytes {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        match self {
            MessageBytes::Loaned(loan) => loan,
            MessageBytes::Copied(copied_bytes) => copied_bytes,
        }
    }
}

/// A message buffer that the subscription lent; dropping it gives the buffer back.
pub struct RosBufferLoan {
    subscription: Arc<SubscriptionHandle>,
    slot: c_int,
    data: *const u8,
    length: usize,
}

// SAFETY: The buffer is not written while it is on loan, and its release is atomic.
unsafe impl Send for RosBufferLoan {}

impl Deref for RosBufferLoan {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        // SAFETY: The buffer holds `length` bytes and stays unchanged until the loan is dropped;
        // `subscription` keeps it allocated.
        unsafe { std::slice::from_raw_parts(self.data, self.length) }
    }
}

impl Drop for RosBufferLoan {
    fn drop(&mut self) {
        // SAFETY: The slot was lent by this subscription and is released once.
        unsafe { raio_ros_release(self.subscription.raw, self.slot) }
    }
}

/// What a take returns: a loaned buffer, or a scratch buffer that the next take overwrites.
pub enum TakenMessage<'a> {
    Loaned(RosBufferLoan),
    Scratch(&'a [u8]),
}

/// The quality of service of a subscription or publisher. Both ends of a topic must agree, as
/// ROS requires: for example, a transient local subscription gets nothing from a volatile
/// publisher.
#[derive(Clone, Copy, Debug)]
pub struct Qos {
    /// How many messages are kept (keep-last history).
    pub depth: usize,
    pub reliable: bool,
    /// Keep the last `depth` messages for subscribers that join later ("latched"), as
    /// `/tf_static`, `/map` and `/robot_description` do.
    pub transient_local: bool,
}

impl Default for Qos {
    /// Reliable, volatile, keeping the last 10 messages: the ROS 2 default profile with a depth
    /// of 10.
    fn default() -> Self {
        Self {
            depth: 10,
            reliable: true,
            transient_local: false,
        }
    }
}

impl Qos {
    /// Reliable and transient local, keeping the last message: what latched topics such as
    /// `/map` and `/robot_description` use. (`/tf_static` publishers keep more; use their depth.)
    pub fn latched() -> Self {
        Self {
            depth: 1,
            reliable: true,
            transient_local: true,
        }
    }
}

/// The node name of every input and output in this process, which share one ROS node.
fn process_node_name() -> String {
    format!("raio_{}", std::process::id())
}

fn to_c_strings(parts: [&str; 3]) -> Result<[CString; 3], String> {
    let mut strings = parts.map(|s| CString::new(s).map_err(|e| e.to_string()));
    if let Some(error) = strings.iter_mut().find_map(|s| s.as_ref().err().cloned()) {
        return Err(error);
    }
    Ok(strings.map(Result::unwrap))
}

/// An open subscription, closed once the subscription and every loan are gone.
struct SubscriptionHandle {
    raw: *mut c_void,
    /// What the middleware's callback uses, if one is set. It lives as long as the subscription
    /// so that a call still running when the callback is cleared finds it.
    arrival_signal: OnceLock<Arc<ArrivalSignal>>,
}

// SAFETY: One thread takes at a time (the `RosSubscription`'s owner, the input's thread or its
// task on the node); loans only release, which the shim makes atomic.
unsafe impl Send for SubscriptionHandle {}
unsafe impl Sync for SubscriptionHandle {}

impl Drop for SubscriptionHandle {
    fn drop(&mut self) {
        // SAFETY: The handle came from raio_ros_open, and nothing uses it any more. Closing it
        // ends the middleware's calls before `arrival_signal` is dropped.
        unsafe { raio_ros_close(self.raw) }
    }
}

/// A subscription that takes serialized messages.
pub struct RosSubscription(Arc<SubscriptionHandle>);

const ERROR_SIZE: usize = 512;

fn error_text(buffer: &[c_char]) -> String {
    // SAFETY: The shim writes a NUL-terminated string into the buffer.
    unsafe { std::ffi::CStr::from_ptr(buffer.as_ptr()) }
        .to_string_lossy()
        .into_owned()
}

impl RosSubscription {
    /// Subscribe to a topic of a type such as `sensor_msgs/msg/Image`.
    pub fn open(topic: &str, message_type: &str, qos: Qos) -> Result<Self, String> {
        let [node, topic, message_type] =
            to_c_strings([&process_node_name(), topic, message_type])?;
        let mut error_buffer = [0 as c_char; ERROR_SIZE];
        // SAFETY: The strings outlive the call; the error buffer has the size passed.
        let subscription_raw = unsafe {
            let (n, t, m) = (node.as_ptr(), topic.as_ptr(), message_type.as_ptr());
            raio_ros_open(
                n,
                t,
                m,
                qos.depth,
                qos.reliable as c_int,
                qos.transient_local as c_int,
                error_buffer.as_mut_ptr(),
                ERROR_SIZE,
            )
        };
        if subscription_raw.is_null() {
            return Err(error_text(&error_buffer));
        }
        Ok(Self(Arc::new(SubscriptionHandle {
            raw: subscription_raw,
            arrival_signal: OnceLock::new(),
        })))
    }

    /// Take the next message, waiting up to `timeout`, or not at all if it is zero.
    pub fn take(&mut self, timeout: Duration) -> Result<Option<TakenMessage<'_>>, String> {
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
unsafe fn take(
    subscription: &Arc<SubscriptionHandle>,
    timeout: Duration,
) -> Result<Option<TakenMessage<'_>>, String> {
    let (mut slot, mut data, mut length) = (0, std::ptr::null(), 0);
    let mut error_buffer = [0 as c_char; ERROR_SIZE];
    let timeout = i64::try_from(timeout.as_nanos()).unwrap_or(i64::MAX);
    // SAFETY: The subscription is open; the out-pointers and error buffer are valid.
    let take_result = unsafe {
        raio_ros_take(
            subscription.raw,
            timeout,
            &mut slot,
            &mut data,
            &mut length,
            error_buffer.as_mut_ptr(),
            ERROR_SIZE,
        )
    };
    match (take_result, slot) {
        (1, -1) => {
            // SAFETY: The scratch buffer holds `length` bytes until the next take, which the
            // caller does not start while the slice lives.
            Ok(Some(TakenMessage::Scratch(unsafe {
                std::slice::from_raw_parts(data, length)
            })))
        }
        (1, slot) => Ok(Some(TakenMessage::Loaned(RosBufferLoan {
            subscription: subscription.clone(),
            slot,
            data,
            length,
        }))),
        (0, _) => Ok(None),
        _ => Err(error_text(&error_buffer)),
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
pub struct RosInputOptions {
    pub qos: Qos,
    /// Lend ROS buffers to the node; false copies every message.
    pub loan: bool,
    /// Have the middleware call back and take on the node's thread; false takes on a thread of
    /// the input's own, which the message must wake first. Middleware without the
    /// callback uses that thread either way.
    pub callback: bool,
}

impl Default for RosInputOptions {
    fn default() -> Self {
        Self {
            qos: Qos::default(),
            loan: true,
            callback: true,
        }
    }
}

/// Where messages go, until the input stops.
struct RosMessageSender {
    action: ActionHandle<RosMessage>,
    loan: bool,
}

impl RosMessageSender {
    /// Send a taken message to the node.
    fn send(&self, taken_message: TakenMessage<'_>) {
        let taken_ns = monotonic_ns();
        let message_bytes = match taken_message {
            TakenMessage::Loaned(loan) if self.loan => MessageBytes::Loaned(loan),
            TakenMessage::Loaned(loan) => MessageBytes::Copied(loan.to_vec()),
            TakenMessage::Scratch(scratch_bytes) => MessageBytes::Copied(scratch_bytes.to_vec()),
        };
        let sent_ns = monotonic_ns();
        self.action.send(RosMessage {
            message_bytes,
            taken_ns,
            sent_ns,
        });
    }

    /// Take and send up to `TAKE_BATCH_SIZE` messages without waiting, ending early when none is
    /// left or the input stops. Return true if the batch was full, so more may be waiting.
    ///
    /// # Safety
    ///
    /// No other take of `subscription` may run at the same time.
    unsafe fn take_and_send_batch(
        &self,
        subscription: &Arc<SubscriptionHandle>,
        is_stopped: &AtomicBool,
    ) -> Result<bool, String> {
        for _ in 0..TAKE_BATCH_SIZE {
            if is_stopped.load(Ordering::Acquire) {
                return Ok(false);
            }
            // SAFETY: The caller makes this the only take; each scratch slice is copied by `send`
            // before the next take.
            match unsafe { take(subscription, Duration::ZERO) }? {
                Some(taken_message) => self.send(taken_message),
                None => return Ok(false),
            }
        }
        Ok(true)
    }
}

/// How many messages the input's task takes each time the node runs it, before other tasks of the
/// node run.
const TAKE_BATCH_SIZE: usize = 8;

/// Return to the node once, asking to run again, so that its other ready tasks run first.
async fn yield_to_node() {
    let mut is_yielded = false;
    std::future::poll_fn(|cx| {
        if is_yielded {
            return Poll::Ready(());
        }
        is_yielded = true;
        cx.waker().wake_by_ref();
        Poll::Pending
    })
    .await
}

/// Run `take_and_send_batch` each time messages arrive, until the input stops or a take fails.
/// After each batch the task returns to the node once, so that the node's other ready tasks run
/// even while messages keep arriving. A full batch may leave messages waiting, so the task then
/// takes again without waiting for another arrival.
async fn take_on_arrival(
    arrival_signal: &ArrivalSignal,
    mut take_and_send_batch: impl FnMut() -> Result<bool, String>,
) {
    while arrival_signal.wait_for_messages().await {
        match take_and_send_batch() {
            Ok(is_batch_full) => {
                if is_batch_full {
                    arrival_signal
                        .is_message_waiting
                        .store(true, Ordering::Release);
                }
                yield_to_node().await;
            }
            Err(take_error) => {
                // Stop, so that the node sees the action close, and keep the error.
                arrival_signal
                    .first_error
                    .lock()
                    .unwrap()
                    .get_or_insert(take_error);
                return;
            }
        }
    }
}

/// How the middleware's callback tells the input's task on the node that messages arrived.
///
/// The callback must not take: some middleware (rmw_zenoh) calls it while holding the lock that
/// a take needs. So it only sets a flag and wakes the task, which takes on the node's thread.
#[derive(Default)]
struct ArrivalSignal {
    is_message_waiting: AtomicBool,
    is_stopped: AtomicBool,
    task_waker: Mutex<Option<Waker>>,
    first_error: Mutex<Option<String>>,
}

impl ArrivalSignal {
    fn wake_task(&self) {
        if let Some(waker) = self
            .task_waker
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            waker.wake();
        }
    }

    /// Wait until messages arrive (true) or the input stops (false).
    async fn wait_for_messages(&self) -> bool {
        std::future::poll_fn(|cx| {
            // Register first: a stop after this check finds the waker, one before it is seen here.
            *self.task_waker.lock().unwrap_or_else(|e| e.into_inner()) = Some(cx.waker().clone());
            if self.is_stopped.load(Ordering::Acquire) {
                return Poll::Ready(false);
            }
            match self.is_message_waiting.swap(false, Ordering::AcqRel) {
                true => Poll::Ready(true),
                false => Poll::Pending,
            }
        })
        .await
    }
}

/// Called by the middleware, from its own thread, when messages arrive.
unsafe extern "C" fn on_message(user_data: *const c_void, _count: usize) {
    // SAFETY: `user_data` is the `ArrivalSignal` held by the subscription's handle, which outlives
    // every call because closing the subscription ends them before the handle is dropped.
    let arrival_signal = unsafe { &*(user_data as *const ArrivalSignal) };
    arrival_signal
        .is_message_waiting
        .store(true, Ordering::Release);
    arrival_signal.wake_task();
}

/// A topic that feeds an action of a node until the input is dropped.
pub struct RosInput {
    input_state: RosInputState,
}

enum RosInputState {
    /// The middleware calls back and a task on the node takes.
    Callback(Arc<SubscriptionHandle>),
    Thread {
        is_stop_requested: Arc<AtomicBool>,
        /// Interrupts the thread's waiting take, so that stopping does not wait for it.
        subscription: Arc<SubscriptionHandle>,
        take_thread: Option<JoinHandle<Result<(), String>>>,
    },
    Stopped,
}

impl RosInput {
    /// Subscribe and send every message to `action`, which belongs to `node`.
    ///
    /// The middleware calls back when messages arrive, and a task of the input's own on `node`
    /// takes them, so a message wakes only the node's thread. Middleware without the callback,
    /// or `RosInputOptions::callback` false, uses a thread of the input's own instead. The subscription
    /// is opened before this returns, so an error surfaces here.
    pub fn start(
        node: &Node,
        topic: &str,
        message_type: &str,
        options: RosInputOptions,
        action: ActionHandle<RosMessage>,
    ) -> Result<Self, String> {
        let subscription = RosSubscription::open(topic, message_type, options.qos)?;
        let message_sender = RosMessageSender {
            action,
            loan: options.loan,
        };
        if options.callback && Self::set_message_callback(&subscription)? {
            let (subscription_handle, arrival_signal) =
                (subscription.0.clone(), Self::arrival_signal(&subscription));
            node.spawn_internal(async move {
                take_on_arrival(&arrival_signal, || {
                    // SAFETY: No other code takes from this subscription.
                    unsafe {
                        message_sender
                            .take_and_send_batch(&subscription_handle, &arrival_signal.is_stopped)
                    }
                })
                .await
            });
            return Ok(Self {
                input_state: RosInputState::Callback(subscription.0),
            });
        }
        Ok(Self {
            input_state: Self::start_take_thread(subscription, message_sender)?,
        })
    }

    fn arrival_signal(subscription: &RosSubscription) -> Arc<ArrivalSignal> {
        subscription
            .0
            .arrival_signal
            .get_or_init(Default::default)
            .clone()
    }

    /// Have the middleware call back; false if it cannot.
    fn set_message_callback(subscription: &RosSubscription) -> Result<bool, String> {
        let arrival_signal = Self::arrival_signal(subscription);
        let mut error_buffer = [0 as c_char; ERROR_SIZE];
        // SAFETY: The subscription is open, and the handle holds `arrival_signal` as long as it is.
        let callback_result = unsafe {
            raio_ros_on_message(
                subscription.0.raw,
                Some(on_message),
                Arc::as_ptr(&arrival_signal) as *const c_void,
                error_buffer.as_mut_ptr(),
                ERROR_SIZE,
            )
        };
        match callback_result {
            1 => Ok(true),
            0 => Ok(false),
            _ => Err(error_text(&error_buffer)),
        }
    }

    fn start_take_thread(
        mut subscription: RosSubscription,
        message_sender: RosMessageSender,
    ) -> Result<RosInputState, String> {
        let is_stop_requested = Arc::new(AtomicBool::new(false));
        let thread_is_stop_requested = is_stop_requested.clone();
        let subscription_handle = subscription.0.clone();
        let take_thread = std::thread::Builder::new()
            .name("raio-ros-input".into())
            .spawn(move || {
                while !thread_is_stop_requested.load(Ordering::Relaxed) {
                    if let Some(taken_message) = subscription.take(Duration::from_millis(100))? {
                        message_sender.send(taken_message);
                    }
                }
                Ok(())
            });
        let take_thread =
            take_thread.map_err(|error| format!("cannot start the ROS thread: {error}"))?;
        Ok(RosInputState::Thread {
            is_stop_requested,
            subscription: subscription_handle,
            take_thread: Some(take_thread),
        })
    }

    /// True if the middleware calls back, false if a thread of the input's own takes.
    pub fn uses_callback(&self) -> bool {
        matches!(self.input_state, RosInputState::Callback(_))
    }

    /// Stop taking messages and return the first error, if any.
    ///
    /// In callback mode the input's task ends when the node next runs it. Called on the node's
    /// thread, as from a task of the node, no take is in progress, so every error is reported;
    /// called from another thread, a take that is still running reports its error by closing the
    /// action instead.
    pub fn stop(mut self) -> Result<(), String> {
        self.stop_taking()
    }

    fn stop_taking(&mut self) -> Result<(), String> {
        match std::mem::replace(&mut self.input_state, RosInputState::Stopped) {
            RosInputState::Callback(subscription_handle) => {
                let mut error_buffer = [0 as c_char; ERROR_SIZE];
                // SAFETY: The subscription is open. A call still running only wakes the task.
                unsafe {
                    raio_ros_on_message(
                        subscription_handle.raw,
                        None,
                        std::ptr::null(),
                        error_buffer.as_mut_ptr(),
                        ERROR_SIZE,
                    )
                };
                let arrival_signal = subscription_handle
                    .arrival_signal
                    .get()
                    .expect("the callback was set");
                // The task ends, and drops the action handle, when the node next runs it.
                arrival_signal.is_stopped.store(true, Ordering::Release);
                arrival_signal.wake_task();
                let first_error = arrival_signal
                    .first_error
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .take();
                first_error.map_or(Ok(()), Err)
            }
            RosInputState::Thread {
                is_stop_requested,
                subscription,
                mut take_thread,
            } => {
                is_stop_requested.store(true, Ordering::Relaxed);
                // SAFETY: The subscription is open; interrupting is safe from any thread.
                unsafe { raio_ros_interrupt(subscription.raw) };
                match take_thread.take() {
                    Some(take_thread) => take_thread
                        .join()
                        .map_err(|_| "the ROS thread panicked".to_string())?,
                    None => Ok(()),
                }
            }
            RosInputState::Stopped => Ok(()),
        }
    }
}

impl Drop for RosInput {
    fn drop(&mut self) {
        let _ = self.stop_taking();
    }
}

/// Publishes serialized messages to a ROS 2 topic, from any thread.
///
/// A node publishes when its task calls [`publish`](Self::publish), so at the node's logical
/// time. The bytes are a serialized message (CDR) of the output's type, for example the bytes
/// of a [`RosMessage`] to relay it unchanged; they are not copied before the middleware
/// serializes them onto the wire.
pub struct RosOutput(*mut c_void);

// SAFETY: rcl publishers may publish from any thread; closing needs `&mut` (Drop).
unsafe impl Send for RosOutput {}
unsafe impl Sync for RosOutput {}

impl RosOutput {
    /// Advertise a topic of a type such as `sensor_msgs/msg/Image`.
    pub fn open(topic: &str, message_type: &str, qos: Qos) -> Result<Self, String> {
        let [node, topic, message_type] =
            to_c_strings([&process_node_name(), topic, message_type])?;
        let mut error_buffer = [0 as c_char; ERROR_SIZE];
        // SAFETY: The strings outlive the call; the error buffer has the size passed.
        let publisher_raw = unsafe {
            raio_ros_publisher_open(
                node.as_ptr(),
                topic.as_ptr(),
                message_type.as_ptr(),
                qos.depth,
                qos.reliable as c_int,
                qos.transient_local as c_int,
                error_buffer.as_mut_ptr(),
                ERROR_SIZE,
            )
        };
        if publisher_raw.is_null() {
            return Err(error_text(&error_buffer));
        }
        Ok(Self(publisher_raw))
    }

    /// Publish a serialized message.
    pub fn publish(&self, cdr: &[u8]) -> Result<(), String> {
        let mut error_buffer = [0 as c_char; ERROR_SIZE];
        // SAFETY: The publisher is open; the bytes and error buffer are valid for the call.
        let publish_result = unsafe {
            raio_ros_publish(
                self.0,
                cdr.as_ptr(),
                cdr.len(),
                error_buffer.as_mut_ptr(),
                ERROR_SIZE,
            )
        };
        match publish_result {
            0 => Ok(()),
            _ => Err(error_text(&error_buffer)),
        }
    }

    /// Wait up to `timeout` until every matched reliable subscription has acknowledged what was
    /// published: true if it has, false on timeout. Closing an output drops what is still in
    /// flight, so a node that publishes just before it stops should wait here first.
    ///
    /// Returns an error if the middleware cannot report acknowledgements, as rmw_zenoh_cpp in
    /// Jazzy cannot: it reports success without waiting.
    pub fn wait_for_acknowledgements(&self, timeout: Duration) -> Result<bool, String> {
        let mut error_buffer = [0 as c_char; ERROR_SIZE];
        let timeout = i64::try_from(timeout.as_nanos()).unwrap_or(i64::MAX);
        // SAFETY: The publisher is open; the error buffer has the size passed.
        match unsafe {
            raio_ros_wait_for_acked(self.0, timeout, error_buffer.as_mut_ptr(), ERROR_SIZE)
        } {
            1 => Ok(true),
            0 => Ok(false),
            -2 => Err("the middleware cannot report acknowledgements".to_string()),
            _ => Err(error_text(&error_buffer)),
        }
    }

    /// How many ROS subscriptions match this output, if the middleware can tell.
    pub fn subscribers(&self) -> Option<usize> {
        // SAFETY: The publisher is open.
        usize::try_from(unsafe { raio_ros_subscribers(self.0) }).ok()
    }
}

impl Drop for RosOutput {
    fn drop(&mut self) {
        // SAFETY: The handle came from raio_ros_publisher_open, and nothing uses it any more.
        unsafe { raio_ros_publisher_close(self.0) }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::pin::pin;
    use std::task::Context;

    use super::*;

    #[test]
    fn the_input_task_returns_to_the_node_after_each_batch_while_messages_keep_arriving() {
        let arrival_signal = ArrivalSignal::default();
        arrival_signal
            .is_message_waiting
            .store(true, Ordering::Release);
        let batch_count = Cell::new(0);
        let take_task = take_on_arrival(&arrival_signal, || {
            batch_count.set(batch_count.get() + 1);
            assert!(
                batch_count.get() <= 3,
                "the task took batch after batch without returning to the node"
            );
            // A message arrives while a batch takes fewer than TAKE_BATCH_SIZE messages.
            arrival_signal
                .is_message_waiting
                .store(true, Ordering::Release);
            Ok(false)
        });
        let mut take_task = pin!(take_task);
        let mut task_context = Context::from_waker(Waker::noop());
        for expected_batch_count in 1..=3 {
            assert!(take_task.as_mut().poll(&mut task_context).is_pending());
            assert_eq!(batch_count.get(), expected_batch_count);
        }
    }

    #[test]
    fn the_input_task_ends_and_keeps_the_error_when_a_take_fails() {
        let arrival_signal = ArrivalSignal::default();
        arrival_signal
            .is_message_waiting
            .store(true, Ordering::Release);
        let take_task = take_on_arrival(&arrival_signal, || Err("take failed".to_string()));
        let mut task_context = Context::from_waker(Waker::noop());
        assert!(pin!(take_task).poll(&mut task_context).is_ready());
        let first_error = arrival_signal.first_error.lock().unwrap().clone();
        assert_eq!(first_error.as_deref(), Some("take failed"));
    }
}
